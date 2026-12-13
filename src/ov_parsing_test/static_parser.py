
import csv
import io
import os
import sqlite3
import zipfile
import requests

GTFS_URL = "https://gtfs.ovapi.nl/nl/gtfs-nl.zip"
ZIP_FILE = "gtfs-nl.zip"
DB_FILE = "gtfs_line26.db"

ROUTE_SHORT_NAME = "26"
ROUTE_TYPE = "0"  # Tram


def download_gtfs():
    if os.path.exists(ZIP_FILE):
        print("Using existing GTFS ZIP.")
        return

    print("Downloading OVapi GTFS...")

    response = requests.get(
        GTFS_URL,
        headers={"User-Agent": "GTFS-Line26-App/1.0"},
        timeout=180,
        stream=True
    )
    response.raise_for_status()

    with open(ZIP_FILE, "wb") as f:
        for chunk in response.iter_content(1024 * 1024):
            if chunk:
                f.write(chunk)

    print("Download completed.")


def csv_reader(archive, filename):
    names = archive.namelist()

    if filename not in names:
        return None

    stream = archive.open(filename)

    text = io.TextIOWrapper(
        stream,
        encoding="utf-8-sig",
        newline=""
    )

    return csv.DictReader(text)


def create_database():
    if os.path.exists(DB_FILE):
        os.remove(DB_FILE)

    conn = sqlite3.connect(DB_FILE)

    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")

    conn.executescript("""
        CREATE TABLE routes (
            route_id TEXT PRIMARY KEY,
            agency_id TEXT,
            agency_name TEXT,
            route_short_name TEXT,
            route_long_name TEXT,
            route_type TEXT,
            route_color TEXT,
            route_text_color TEXT
        );

        CREATE TABLE trips (
            trip_id TEXT PRIMARY KEY,
            route_id TEXT,
            service_id TEXT,
            direction_id TEXT,
            trip_headsign TEXT,
            shape_id TEXT
        );

        CREATE TABLE stops (
            stop_id TEXT PRIMARY KEY,
            stop_name TEXT,
            stop_lat REAL,
            stop_lon REAL,
            location_type TEXT,
            parent_station TEXT
        );

        CREATE TABLE stop_times (
            trip_id TEXT,
            stop_id TEXT,
            stop_sequence INTEGER,
            arrival_time TEXT,
            departure_time TEXT,
            pickup_type TEXT,
            drop_off_type TEXT
        );

        CREATE TABLE calendar (
            service_id TEXT PRIMARY KEY,
            monday TEXT,
            tuesday TEXT,
            wednesday TEXT,
            thursday TEXT,
            friday TEXT,
            saturday TEXT,
            sunday TEXT,
            start_date TEXT,
            end_date TEXT
        );

        CREATE TABLE calendar_dates (
            service_id TEXT,
            date TEXT,
            exception_type TEXT
        );

        CREATE INDEX idx_trip_route ON trips(route_id);
        CREATE INDEX idx_trip_service ON trips(service_id);
        CREATE INDEX idx_stop_times_trip ON stop_times(trip_id);
        CREATE INDEX idx_stop_times_stop ON stop_times(stop_id);
        CREATE INDEX idx_stop_sequence
            ON stop_times(trip_id, stop_sequence);
    """)

    return conn


def parse_static_gtfs():
    download_gtfs()

    conn = create_database()

    with zipfile.ZipFile(ZIP_FILE) as archive:

        # ------------------------------------------
        # AGENCIES
        # ------------------------------------------

        agency_names = {}

        reader = csv_reader(archive, "agency.txt")

        if reader:
            for row in reader:
                agency_names[row.get("agency_id", "")] = (
                    row.get("agency_name", "Unknown")
                )

        # ------------------------------------------
        # ROUTES
        # ------------------------------------------

        print("Finding tram 26 routes...")

        route_ids = set()
        route_rows = []

        reader = csv_reader(archive, "routes.txt")

        for row in reader:

            if row.get("route_short_name", "").strip() != ROUTE_SHORT_NAME:
                continue

            if row.get("route_type", "") != ROUTE_TYPE:
                continue

            route_id = row["route_id"]
            route_ids.add(route_id)

            agency_id = row.get("agency_id", "")

            route_rows.append((
                route_id,
                agency_id,
                agency_names.get(agency_id, "Unknown"),
                row.get("route_short_name", ""),
                row.get("route_long_name", ""),
                row.get("route_type", ""),
                row.get("route_color", ""),
                row.get("route_text_color", "")
            ))

        if not route_ids:
            raise RuntimeError("No tram 26 routes found.")

        conn.executemany("""
            INSERT INTO routes VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, route_rows)

        print(f"Found {len(route_ids)} routes.")

        # ------------------------------------------
        # TRIPS
        # ------------------------------------------

        print("Reading trips...")

        trip_ids = set()
        service_ids = set()
        trip_rows = []

        reader = csv_reader(archive, "trips.txt")

        for row in reader:

            if row["route_id"] not in route_ids:
                continue

            trip_id = row["trip_id"]

            trip_ids.add(trip_id)
            service_ids.add(row["service_id"])

            trip_rows.append((
                trip_id,
                row["route_id"],
                row["service_id"],
                row.get("direction_id", ""),
                row.get("trip_headsign", ""),
                row.get("shape_id", "")
            ))

        conn.executemany("""
            INSERT INTO trips VALUES (?, ?, ?, ?, ?, ?)
        """, trip_rows)

        print(f"Found {len(trip_ids)} trips.")

        # ------------------------------------------
        # STOP TIMES
        # ------------------------------------------

        print("Reading stop_times...")

        stop_ids = set()
        batch = []
        total = 0

        reader = csv_reader(archive, "stop_times.txt")

        for row in reader:

            if row["trip_id"] not in trip_ids:
                continue

            stop_ids.add(row["stop_id"])

            batch.append((
                row["trip_id"],
                row["stop_id"],
                int(row["stop_sequence"]),
                row.get("arrival_time", ""),
                row.get("departure_time", ""),
                row.get("pickup_type", ""),
                row.get("drop_off_type", "")
            ))

            if len(batch) >= 10000:
                conn.executemany("""
                    INSERT INTO stop_times
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """, batch)

                total += len(batch)
                batch.clear()

        if batch:
            conn.executemany("""
                INSERT INTO stop_times
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, batch)

            total += len(batch)

        print(f"Stored {total} stop times.")

        # ------------------------------------------
        # STOPS
        # ------------------------------------------

        print("Reading stops...")

        batch = []

        reader = csv_reader(archive, "stops.txt")

        for row in reader:

            if row["stop_id"] not in stop_ids:
                continue

            lat = row.get("stop_lat", "")
            lon = row.get("stop_lon", "")

            batch.append((
                row["stop_id"],
                row.get("stop_name", ""),
                float(lat) if lat else None,
                float(lon) if lon else None,
                row.get("location_type", ""),
                row.get("parent_station", "")
            ))

            if len(batch) >= 5000:
                conn.executemany("""
                    INSERT INTO stops VALUES (?, ?, ?, ?, ?, ?)
                """, batch)

                batch.clear()

        if batch:
            conn.executemany("""
                INSERT INTO stops VALUES (?, ?, ?, ?, ?, ?)
            """, batch)

        # ------------------------------------------
        # CALENDAR
        # ------------------------------------------

        print("Reading calendar...")

        reader = csv_reader(archive, "calendar.txt")

        if reader:
            batch = []

            for row in reader:

                if row["service_id"] not in service_ids:
                    continue

                batch.append((
                    row["service_id"],
                    row["monday"],
                    row["tuesday"],
                    row["wednesday"],
                    row["thursday"],
                    row["friday"],
                    row["saturday"],
                    row["sunday"],
                    row["start_date"],
                    row["end_date"]
                ))

            conn.executemany("""
                INSERT INTO calendar
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, batch)

        # ------------------------------------------
        # CALENDAR DATES
        # ------------------------------------------

        print("Reading calendar_dates...")

        reader = csv_reader(archive, "calendar_dates.txt")

        if reader:
            batch = []

            for row in reader:

                if row["service_id"] not in service_ids:
                    continue

                batch.append((
                    row["service_id"],
                    row["date"],
                    row["exception_type"]
                ))

                if len(batch) >= 10000:
                    conn.executemany("""
                        INSERT INTO calendar_dates
                        VALUES (?, ?, ?)
                    """, batch)

                    batch.clear()

            if batch:
                conn.executemany("""
                    INSERT INTO calendar_dates
                    VALUES (?, ?, ?)
                """, batch)

    conn.commit()

    print("\nSTATIC IMPORT COMPLETE")

    for table in (
        "routes",
        "trips",
        "stops",
        "stop_times",
        "calendar",
        "calendar_dates"
    ):
        count = conn.execute(
            f"SELECT COUNT(*) FROM {table}"
        ).fetchone()[0]

        print(f"{table}: {count}")

    print("\nAVAILABLE TRAM 26 ROUTES:")

    for row in conn.execute("""
        SELECT route_id, agency_name, route_long_name
        FROM routes
        ORDER BY agency_name
    """):
        print(tuple(row))

    conn.close()


if __name__ == "__main__":
    parse_static_gtfs()
