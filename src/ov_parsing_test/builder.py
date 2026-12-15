"""OVapi GTFS database builder."""
import csv
import io
import logging
import os
import sqlite3
import zipfile
from pathlib import Path
from typing import Optional

import requests

BASE_DIR = Path(__file__).resolve().parent
RESOURCES_DIR = BASE_DIR / "resources"
RESOURCES_DIR.mkdir(exist_ok=True)
GTFS_URL = "https://gtfs.ovapi.nl/nl/gtfs-nl.zip"
ZIP_FILE = RESOURCES_DIR / "gtfs-nl.zip"
DB_FILE = RESOURCES_DIR / "gtfs_nl.db"
CITY_OVERRIDES_FILE = RESOURCES_DIR / "stop_city_overrides.csv"
USER_AGENT = "OVapi-GTFS-Explorer/1.0 (local personal project)"
BATCH_SIZE = 20000
log = logging.getLogger("ovapi.builder")

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA temp_store=MEMORY;
CREATE TABLE routes (
    route_id TEXT PRIMARY KEY,
    agency_id TEXT,
    agency_name TEXT,
    route_short_name TEXT,
    route_long_name TEXT,
    route_desc TEXT,
    route_type TEXT,
    route_color TEXT,
    route_text_color TEXT
);
CREATE TABLE trips (
    trip_id TEXT PRIMARY KEY,
    route_id TEXT NOT NULL,
    service_id TEXT,
    direction_id TEXT,
    trip_headsign TEXT,
    trip_short_name TEXT,
    shape_id TEXT
);
CREATE TABLE stops (
    stop_id TEXT PRIMARY KEY,
    stop_code TEXT,
    stop_name TEXT,
    stop_desc TEXT,
    stop_lat REAL,
    stop_lon REAL,
    zone_id TEXT,
    location_type TEXT,
    parent_station TEXT,
    platform_code TEXT,
    city TEXT
);
CREATE TABLE stop_times (
    trip_id TEXT NOT NULL,
    stop_id TEXT NOT NULL,
    stop_sequence INTEGER NOT NULL,
    arrival_time TEXT,
    departure_time TEXT,
    pickup_type TEXT,
    drop_off_type TEXT,
    PRIMARY KEY (trip_id, stop_sequence)
);
CREATE TABLE calendar (
    service_id TEXT PRIMARY KEY,
    monday TEXT, tuesday TEXT, wednesday TEXT, thursday TEXT,
    friday TEXT, saturday TEXT, sunday TEXT,
    start_date TEXT, end_date TEXT
);
CREATE TABLE calendar_dates (
    service_id TEXT,
    date TEXT,
    exception_type TEXT
);
CREATE TABLE stop_city_overrides (
    stop_id TEXT PRIMARY KEY,
    city TEXT NOT NULL
);
CREATE INDEX idx_routes_number ON routes(route_short_name);
CREATE INDEX idx_routes_type ON routes(route_type);
CREATE INDEX idx_trips_route ON trips(route_id);
CREATE INDEX idx_trips_headsign ON trips(trip_headsign);
CREATE INDEX idx_stop_times_trip ON stop_times(trip_id);
CREATE INDEX idx_stop_times_stop ON stop_times(stop_id);
CREATE INDEX idx_stop_times_stop_trip ON stop_times(stop_id, trip_id);
CREATE INDEX idx_stops_name ON stops(stop_name);
CREATE INDEX idx_stops_city ON stops(city);
CREATE INDEX idx_calendar_dates_date ON calendar_dates(date);
"""


def download_gtfs():
    if ZIP_FILE.exists() and ZIP_FILE.stat().st_size > 1_000_000:
        log.info("Using existing GTFS ZIP: %s", ZIP_FILE)
        return
    log.info("Downloading nationwide OVapi GTFS (large file)...")
    headers = {"User-Agent": USER_AGENT, "Accept-Encoding": "gzip"}
    with requests.get(GTFS_URL, headers=headers, timeout=(30, 600), stream=True) as response:
        response.raise_for_status()
        temp_file = ZIP_FILE.with_suffix(".zip.part")
        with open(temp_file, "wb") as out:
            for chunk in response.iter_content(1024 * 1024):
                if chunk:
                    out.write(chunk)
        os.replace(temp_file, ZIP_FILE)
    log.info("Download complete: %.1f MB", ZIP_FILE.stat().st_size / 1_000_000)


def archive_member(archive: zipfile.ZipFile, filename: str) -> Optional[str]:
    # Supports both root-level files and ZIPs with a containing directory.
    matches = [name for name in archive.namelist() if name.rsplit("/", 1)[-1].lower() == filename.lower()]
    return matches[0] if matches else None


def rows_from_zip(archive: zipfile.ZipFile, filename: str):
    member = archive_member(archive, filename)
    if not member:
        return
    with archive.open(member) as raw:
        text = io.TextIOWrapper(raw, encoding="utf-8-sig", newline="")
        yield from csv.DictReader(text)


def safe_float(value):
    try:
        return float(value) if value not in (None, "") else None
    except (TypeError, ValueError):
        return None


def get_city_field(row):
    # These are optional non-standard/locality fields; standard GTFS does not require city.
    for key in ("municipality", "city", "locality", "town", "stop_city", "gemeente", "woonplaats"):
        value = (row.get(key) or "").strip()
        if value:
            return value
    return ""


def load_city_overrides(conn):
    if not CITY_OVERRIDES_FILE.exists():
        return 0
    count = 0
    with open(CITY_OVERRIDES_FILE, encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames or not {"stop_id", "city"}.issubset(set(reader.fieldnames)):
            raise ValueError("stop_city_overrides.csv must have columns: stop_id,city")
        batch = []
        for row in reader:
            stop_id = (row.get("stop_id") or "").strip()
            city = (row.get("city") or "").strip()
            if stop_id and city:
                batch.append((stop_id, city))
        if batch:
            conn.executemany("INSERT OR REPLACE INTO stop_city_overrides(stop_id, city) VALUES (?, ?)", batch)
            conn.executemany("UPDATE stops SET city=? WHERE stop_id=?", [(city, stop_id) for stop_id, city in batch])
            count = len(batch)
    return count


def build_database(force=False):
    if DB_FILE.exists() and not force:
        log.info("Database already exists: %s (delete it or run with --rebuild to recreate)", DB_FILE)
        return
    download_gtfs()
    temp_db = DB_FILE.with_suffix(".db.building")
    if temp_db.exists():
        temp_db.unlink()
    conn = sqlite3.connect(temp_db)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.executescript(SCHEMA)

    try:
        with zipfile.ZipFile(ZIP_FILE) as archive:
            log.info("Importing agencies...")
            agency_names = {}
            for row in rows_from_zip(archive, "agency.txt") or []:
                agency_names[(row.get("agency_id") or "").strip()] = (row.get("agency_name") or "Unknown").strip()
            if len(agency_names) == 1 and "" in agency_names:
                default_agency = next(iter(agency_names.values()))
            else:
                default_agency = "Unknown"

            log.info("Importing all routes...")
            batch, route_count = [], 0
            for row in rows_from_zip(archive, "routes.txt") or []:
                agency_id = (row.get("agency_id") or "").strip()
                batch.append((
                    row.get("route_id", ""), agency_id,
                    agency_names.get(agency_id, default_agency),
                    row.get("route_short_name", ""), row.get("route_long_name", ""),
                    row.get("route_desc", ""), row.get("route_type", ""),
                    row.get("route_color", ""), row.get("route_text_color", "")
                ))
                if len(batch) >= BATCH_SIZE:
                    conn.executemany("INSERT OR REPLACE INTO routes VALUES (?,?,?,?,?,?,?,?,?)", batch)
                    route_count += len(batch);
                    batch.clear()
            if batch:
                conn.executemany("INSERT OR REPLACE INTO routes VALUES (?,?,?,?,?,?,?,?,?)", batch)
                route_count += len(batch)
            log.info("Imported %s routes", route_count)

            log.info("Importing all trips...")
            batch, trip_count = [], 0
            for row in rows_from_zip(archive, "trips.txt") or []:
                batch.append((row.get("trip_id", ""), row.get("route_id", ""), row.get("service_id", ""),
                              row.get("direction_id", ""), row.get("trip_headsign", ""),
                              row.get("trip_short_name", ""), row.get("shape_id", "")))
                if len(batch) >= BATCH_SIZE:
                    conn.executemany("INSERT OR REPLACE INTO trips VALUES (?,?,?,?,?,?,?)", batch)
                    trip_count += len(batch);
                    batch.clear()
            if batch:
                conn.executemany("INSERT OR REPLACE INTO trips VALUES (?,?,?,?,?,?,?)", batch)
                trip_count += len(batch)
            log.info("Imported %s trips", trip_count)

            log.info("Importing all stops...")
            batch, stop_count = [], 0
            for row in rows_from_zip(archive, "stops.txt") or []:
                batch.append((row.get("stop_id", ""), row.get("stop_code", ""), row.get("stop_name", ""),
                              row.get("stop_desc", ""), safe_float(row.get("stop_lat")),
                              safe_float(row.get("stop_lon")),
                              row.get("zone_id", ""), row.get("location_type", ""), row.get("parent_station", ""),
                              row.get("platform_code", ""), get_city_field(row)))
                if len(batch) >= BATCH_SIZE:
                    conn.executemany("INSERT OR REPLACE INTO stops VALUES (?,?,?,?,?,?,?,?,?,?,?)", batch)
                    stop_count += len(batch);
                    batch.clear()
            if batch:
                conn.executemany("INSERT OR REPLACE INTO stops VALUES (?,?,?,?,?,?,?,?,?,?,?)", batch)
                stop_count += len(batch)
            log.info("Imported %s stops", stop_count)

            log.info("Importing stop_times (largest table; this may take a while)...")
            batch, stop_time_count = [], 0
            for row in rows_from_zip(archive, "stop_times.txt") or []:
                try:
                    sequence = int(row.get("stop_sequence", "0"))
                except ValueError:
                    continue
                batch.append((row.get("trip_id", ""), row.get("stop_id", ""), sequence,
                              row.get("arrival_time", ""), row.get("departure_time", ""),
                              row.get("pickup_type", ""), row.get("drop_off_type", "")))
                if len(batch) >= BATCH_SIZE:
                    conn.executemany("INSERT OR REPLACE INTO stop_times VALUES (?,?,?,?,?,?,?)", batch)
                    stop_time_count += len(batch);
                    batch.clear()
                    if stop_time_count and stop_time_count % 1_000_000 == 0:
                        log.info("Imported %s stop-time rows", stop_time_count)
            if batch:
                conn.executemany("INSERT OR REPLACE INTO stop_times VALUES (?,?,?,?,?,?,?)", batch)
                stop_time_count += len(batch)
            log.info("Imported %s stop-time rows", stop_time_count)

            log.info("Importing calendars (calendar.txt is optional in some OVapi snapshots)...")
            batch = []
            for row in rows_from_zip(archive, "calendar.txt") or []:
                batch.append(tuple(row.get(k, "") for k in (
                    "service_id", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday",
                    "start_date", "end_date")))
            if batch:
                conn.executemany("INSERT OR REPLACE INTO calendar VALUES (?,?,?,?,?,?,?,?,?,?)", batch)

            batch, calendar_date_count = [], 0
            for row in rows_from_zip(archive, "calendar_dates.txt") or []:
                batch.append((row.get("service_id", ""), row.get("date", ""), row.get("exception_type", "")))
                if len(batch) >= BATCH_SIZE:
                    conn.executemany("INSERT INTO calendar_dates VALUES (?,?,?)", batch)
                    calendar_date_count += len(batch);
                    batch.clear()
            if batch:
                conn.executemany("INSERT INTO calendar_dates VALUES (?,?,?)", batch)
                calendar_date_count += len(batch)
            log.info("Imported %s calendar-date exceptions", calendar_date_count)

        # Materialize each trip's terminal stop once. Runtime searches then join
        # this compact table instead of ranking the entire stop_times table repeatedly.
        conn.execute("""CREATE TABLE trip_ends AS
        SELECT st.trip_id, st.stop_id
        FROM stop_times st
                 JOIN (SELECT trip_id, MAX(stop_sequence) AS max_sequence
                       FROM stop_times
                       GROUP BY trip_id) last
                      ON last.trip_id = st.trip_id AND last.max_sequence = st.stop_sequence
                     """)
        conn.execute("CREATE UNIQUE INDEX idx_trip_ends_trip ON trip_ends(trip_id)")
        overrides = load_city_overrides(conn)
        conn.commit()
        # Indexes are created in schema; optimize after bulk import.
        conn.execute("ANALYZE")
        conn.commit()
        conn.close()
        if DB_FILE.exists():
            DB_FILE.unlink()
        os.replace(temp_db, DB_FILE)
        log.info("Database ready: %s", DB_FILE)
        if overrides:
            log.info("Applied %s city overrides", overrides)
        log.info("If the Cities filter is empty, populate %s with stop_id,city rows.", CITY_OVERRIDES_FILE.name)
    except Exception:
        conn.rollback()
        conn.close()
        raise
