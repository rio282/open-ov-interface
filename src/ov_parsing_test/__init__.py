import csv
import io
import os
import sqlite3
import zipfile
import logging
from pathlib import Path
from typing import Optional
from datetime import datetime, date, timedelta
from zoneinfo import ZoneInfo
from threading import Lock

import requests
from fastapi import FastAPI, Query, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse

# Nationwide OVapi GTFS importer + searchable web UI.
BASE_DIR = Path(__file__).resolve().parent
GTFS_URL = "https://gtfs.ovapi.nl/nl/gtfs-nl.zip"
ZIP_FILE = BASE_DIR / "gtfs-nl.zip"
DB_FILE = BASE_DIR / "gtfs_nl.db"
CITY_OVERRIDES_FILE = BASE_DIR / "stop_city_overrides.csv"
USER_AGENT = "OVapi-GTFS-Explorer/1.0 (local personal project)"
BATCH_SIZE = 20000
_TRIP_ENDS_READY = False
_TRIP_ENDS_LOCK = Lock()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("gtfs-importer")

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
        log.info("Database already exists: %s (delete it or run with --build to recreate)", DB_FILE)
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
              ON last.trip_id=st.trip_id AND last.max_sequence=st.stop_sequence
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


def ensure_trip_ends(conn):
    """Create the terminal-stop lookup once for older databases."""
    global _TRIP_ENDS_READY
    if _TRIP_ENDS_READY:
        return
    with _TRIP_ENDS_LOCK:
        if _TRIP_ENDS_READY:
            return
        exists = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='trip_ends'").fetchone()
        if not exists:
            log.info("Creating one-time trip terminal-stop index; first startup may take a little while...")
            conn.execute("""CREATE TABLE trip_ends AS
            SELECT st.trip_id, st.stop_id
            FROM stop_times st
                     JOIN (SELECT trip_id, MAX(stop_sequence) AS max_sequence
                           FROM stop_times
                           GROUP BY trip_id) last
                  ON last.trip_id=st.trip_id AND last.max_sequence=st.stop_sequence
                         """)
            conn.execute("CREATE UNIQUE INDEX idx_trip_ends_trip ON trip_ends(trip_id)")
            conn.commit()
            log.info("Trip terminal-stop lookup is ready")
        _TRIP_ENDS_READY = True


def db_conn():
    if not DB_FILE.exists():
        raise RuntimeError(f"Database not found: {DB_FILE}. Run: python static_parser_app.py --rebuild")
    conn = sqlite3.connect(DB_FILE, timeout=60)
    conn.row_factory = sqlite3.Row
    ensure_trip_ends(conn)
    return conn


app = FastAPI(title="OVapi Departure Search", version="4.0")
WEB_ENABLED = False  # Enabled only by the command-line --web flag.
AMSTERDAM_TZ = ZoneInfo("Europe/Amsterdam")
MODE_NAMES = {0: "Tram", 1: "Metro", 2: "Rail", 3: "Bus", 4: "Ferry", 5: "Cable tram", 6: "Gondola", 7: "Funicular"}


@app.get("/")
def home():
    # Keep the browser UI opt-in. The API remains available in both modes.
    if not WEB_ENABLED:
        return JSONResponse({
            "service": "OVapi Departure Search API",
            "web_ui_enabled": False,
            "api_docs": "/docs",
        })
    html_path = BASE_DIR / "index.html"
    if not html_path.exists():
        raise HTTPException(status_code=500, detail="index.html is missing next to static_parser_app.py")
    return HTMLResponse(
        html_path.read_text(encoding="utf-8"),
        headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0", "Pragma": "no-cache"},
    )


def get_destination_expression():
    return "COALESCE(NULLIF(t.trip_headsign,''), final_stop.stop_name, '')"


def stop_city_clause(city: Optional[str], alias: str = "s"):
    if city and city.strip():
        return f" AND {alias}.city = ?", [city.strip()]
    return "", []


@app.get("/api/cities")
def cities():
    with db_conn() as conn:
        rows = conn.execute(
            "SELECT city, COUNT(*) AS stop_count FROM stops WHERE city IS NOT NULL AND TRIM(city)<>'' GROUP BY city ORDER BY city COLLATE NOCASE").fetchall()
    return {"count": len(rows), "cities": [dict(r) for r in rows]}


@app.get("/api/stops")
def stop_options(q: str = Query("", max_length=100), city: Optional[str] = None, limit: int = Query(30, ge=1, le=100)):
    city_sql, params = stop_city_clause(city)
    query = q.strip()
    if query:
        sql = f"""SELECT stop_id, stop_name, city, platform_code, stop_code
                  FROM stops s WHERE COALESCE(location_type,'0') IN ('0','')
                  AND (s.stop_name LIKE ? OR s.stop_code LIKE ? OR s.stop_id LIKE ?) {city_sql}
                  ORDER BY CASE WHEN s.stop_name LIKE ? THEN 0 ELSE 1 END, s.stop_name COLLATE NOCASE
                  LIMIT ?"""
        args = [f"%{query}%", f"%{query}%", f"%{query}%", *params, f"{query}%", limit]
    else:
        sql = f"""SELECT stop_id, stop_name, city, platform_code, stop_code
                  FROM stops s WHERE COALESCE(location_type,'0') IN ('0','') {city_sql}
                  ORDER BY s.stop_name COLLATE NOCASE LIMIT ?"""
        args = [*params, limit]
    with db_conn() as conn:
        rows = conn.execute(sql, args).fetchall()
        # Direction-specific stop IDs can share the same public stop name.
        # Distinguish them by the trip's terminal station, NOT the next stop
        # in the sequence. This gives labels such as "towards <end station>".
        stop_ids = [row["stop_id"] for row in rows]
        if stop_ids:
            placeholders = ",".join("?" for _ in stop_ids)
            direction_rows = conn.execute(f"""
                WITH terminal_counts AS (
                    SELECT current_st.stop_id,
                           terminal_stop.stop_name AS towards_station,
                           COUNT(*) AS trip_count
                    FROM stop_times current_st
                    JOIN trip_ends te ON te.trip_id=current_st.trip_id
                    JOIN stops terminal_stop ON terminal_stop.stop_id=te.stop_id
                    WHERE current_st.stop_id IN ({placeholders})
                      AND terminal_stop.stop_name IS NOT NULL
                      AND TRIM(terminal_stop.stop_name) <> ''
                    GROUP BY current_st.stop_id, terminal_stop.stop_name
                )
                SELECT stop_id, towards_station
                FROM (
                    SELECT stop_id, towards_station,
                           ROW_NUMBER() OVER (
                               PARTITION BY stop_id
                               ORDER BY trip_count DESC, towards_station COLLATE NOCASE
                           ) AS rn
                    FROM terminal_counts
                )
                WHERE rn=1
            """, stop_ids).fetchall()
            directions = {r["stop_id"]: r["towards_station"] for r in direction_rows}
        else:
            directions = {}
    result_stops = []
    for row in rows:
        item = dict(row)
        item["towards_station"] = directions.get(item["stop_id"])
        result_stops.append(item)
    return {"count": len(result_stops), "stops": result_stops}


def stop_trip_filter(stop_id: str):
    return "EXISTS (SELECT 1 FROM stop_times at_stop WHERE at_stop.trip_id=t.trip_id AND at_stop.stop_id=? AND COALESCE(at_stop.pickup_type,'0') <> '1')", [
        stop_id]


def trip_end_cte():
    # trip_ends is precomputed once during import (or one-time migration).
    return "WITH trip_end AS (SELECT trip_id, stop_id, 1 AS rn FROM trip_ends)"


@app.get("/api/options/lines")
def line_options(stop_id: str = Query(..., min_length=1)):
    exists_sql, params = stop_trip_filter(stop_id)
    sql = f"""SELECT DISTINCT r.route_id, r.route_short_name AS route_number, r.route_long_name,
               r.route_type, r.agency_name
               FROM trips t JOIN routes r ON r.route_id=t.route_id
               WHERE {exists_sql}
               ORDER BY r.route_short_name COLLATE NOCASE, r.agency_name"""
    with db_conn() as conn:
        rows = conn.execute(sql, params).fetchall()
    result = []
    for row in rows:
        item = dict(row)
        try:
            rt = int(item.get("route_type") or -1)
        except (TypeError, ValueError):
            rt = -1
        item["mode"] = MODE_NAMES.get(rt, f"Type {rt}")
        result.append(item)
    return {"count": len(result), "lines": result}


@app.get("/api/options/destinations")
def destination_options(stop_id: str = Query(..., min_length=1)):
    exists_sql, params = stop_trip_filter(stop_id)
    sql = f"""{trip_end_cte()}
        SELECT DISTINCT COALESCE(NULLIF(t.trip_headsign,''), final_stop.stop_name, '') AS destination
        FROM trips t LEFT JOIN trip_end te ON te.trip_id=t.trip_id AND te.rn=1
        LEFT JOIN stops final_stop ON final_stop.stop_id=te.stop_id
        WHERE {exists_sql} AND COALESCE(NULLIF(t.trip_headsign,''), final_stop.stop_name, '') <> ''
        ORDER BY destination COLLATE NOCASE"""
    with db_conn() as conn:
        rows = conn.execute(sql, params).fetchall()
    return {"count": len(rows), "destinations": [dict(r) for r in rows]}


@app.get("/api/route/{route_id}/destinations")
def route_destinations(route_id: str, stop_id: str = Query(..., min_length=1)):
    exists_sql, params = stop_trip_filter(stop_id)
    sql = f"""{trip_end_cte()}
        SELECT COALESCE(NULLIF(t.trip_headsign,''), final_stop.stop_name, '') AS destination,
               COUNT(DISTINCT t.trip_id) AS trip_count
        FROM trips t LEFT JOIN trip_end te ON te.trip_id=t.trip_id AND te.rn=1
        LEFT JOIN stops final_stop ON final_stop.stop_id=te.stop_id
        WHERE t.route_id=? AND {exists_sql}
          AND COALESCE(NULLIF(t.trip_headsign,''), final_stop.stop_name, '') <> ''
        GROUP BY destination ORDER BY destination COLLATE NOCASE"""
    with db_conn() as conn:
        rows = conn.execute(sql, [route_id, *params]).fetchall()
    return {"destinations": [dict(r) for r in rows]}


@app.get("/api/options/routes")
def routes_for_destination(stop_id: str = Query(..., min_length=1), destination: str = Query(..., min_length=1)):
    exists_sql, params = stop_trip_filter(stop_id)
    sql = f"""{trip_end_cte()}
        SELECT DISTINCT r.route_id, r.route_short_name AS route_number, r.route_long_name,
               r.route_type, r.agency_name
        FROM trips t JOIN routes r ON r.route_id=t.route_id
        LEFT JOIN trip_end te ON te.trip_id=t.trip_id AND te.rn=1
        LEFT JOIN stops final_stop ON final_stop.stop_id=te.stop_id
        WHERE {exists_sql}
          AND COALESCE(NULLIF(t.trip_headsign,''), final_stop.stop_name, '')=?
        ORDER BY r.route_short_name COLLATE NOCASE, r.agency_name"""
    with db_conn() as conn:
        rows = conn.execute(sql, [*params, destination.strip()]).fetchall()
    result = []
    for row in rows:
        item = dict(row)
        try:
            rt = int(item.get("route_type") or -1)
        except (TypeError, ValueError):
            rt = -1
        item["mode"] = MODE_NAMES.get(rt, f"Type {rt}")
        result.append(item)
    return {"count": len(result), "lines": result}


def active_services(conn, service_date: date):
    ymd = service_date.strftime("%Y%m%d")
    weekday_col = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"][service_date.weekday()]
    rows = conn.execute(f"SELECT service_id FROM calendar WHERE {weekday_col}='1' AND start_date<=? AND end_date>=?",
                        (ymd, ymd)).fetchall()
    active = {r[0] for r in rows}
    for row in conn.execute("SELECT service_id, exception_type FROM calendar_dates WHERE date=?", (ymd,)).fetchall():
        if str(row["exception_type"]) == "1":
            active.add(row["service_id"])
        elif str(row["exception_type"]) == "2":
            active.discard(row["service_id"])
    # Some feeds provide only calendar_dates. This correctly handles those dates.
    return active


def gtfs_seconds(value: Optional[str]):
    if not value:
        return None
    try:
        parts = value.split(":")
        if len(parts) != 3: return None
        return int(parts[0]) * 3600 + int(parts[1]) * 60 + int(parts[2])
    except (TypeError, ValueError):
        return None


# Direction-specific departure filtering: supplied by the selected stop autocomplete entry.
def departure_rows_for_date(conn, service_date: date, stop_id: str, route_id: Optional[str], destination: Optional[str],
                            towards_station: Optional[str]):
    services = active_services(conn, service_date)
    if not services:
        return []
    placeholders = ",".join("?" for _ in services)
    filters = [stop_id, *sorted(services)]
    extra = ""
    if route_id:
        extra += " AND r.route_id=?"
        filters.append(route_id)
    if destination:
        extra += " AND COALESCE(NULLIF(t.trip_headsign,''), final_stop.stop_name, '')=?"
        filters.append(destination)
    if towards_station:
        # The selected autocomplete entry represents this terminal direction.
        # Filter by the actual final stop, not the next stop or trip headsign.
        extra += " AND final_stop.stop_name=?"
        filters.append(towards_station)
    sql = f"""{trip_end_cte()}
        SELECT st.departure_time, st.arrival_time, st.stop_sequence,
               r.route_id, r.route_short_name AS route_number, r.route_type, r.route_long_name,
               r.agency_name, t.trip_id,
               COALESCE(NULLIF(t.trip_headsign,''), final_stop.stop_name, '') AS destination,
               s.stop_name AS stop_name, s.platform_code AS platform_code
        FROM stop_times st JOIN trips t ON t.trip_id=st.trip_id
        JOIN routes r ON r.route_id=t.route_id
        JOIN stops s ON s.stop_id=st.stop_id
        LEFT JOIN trip_end te ON te.trip_id=t.trip_id AND te.rn=1
        LEFT JOIN stops final_stop ON final_stop.stop_id=te.stop_id
        WHERE st.stop_id=? AND COALESCE(st.pickup_type,'0') <> '1'
          AND t.service_id IN ({placeholders}) {extra}
          AND COALESCE(st.departure_time, st.arrival_time) IS NOT NULL
        ORDER BY st.departure_time"""
    result = []
    for row in conn.execute(sql, filters).fetchall():
        seconds = gtfs_seconds(row["departure_time"] or row["arrival_time"])
        if seconds is None: continue
        departure_dt = datetime.combine(service_date, datetime.min.time(), AMSTERDAM_TZ) + timedelta(seconds=seconds)
        item = dict(row)
        item["departure_epoch"] = int(departure_dt.timestamp())
        item["departure_iso"] = departure_dt.isoformat()
        item["departure_time_display"] = departure_dt.strftime("%H:%M")
        item["service_date"] = service_date.isoformat()
        try:
            rt = int(item.get("route_type") or -1)
        except (TypeError, ValueError):
            rt = -1
        item["mode"] = MODE_NAMES.get(rt, f"Type {rt}")
        result.append(item)
    return result


@app.get("/api/departures")
def departures(
        stop_id: str = Query(..., min_length=1),
        route_id: Optional[str] = None,
        destination: Optional[str] = None,
        towards_station: Optional[str] = None,
        limit: int = Query(12, ge=1, le=100),
        before_epoch: Optional[int] = None,
):
    now = datetime.now(AMSTERDAM_TZ)
    today = now.date()
    with db_conn() as conn:
        stop = conn.execute("SELECT stop_id, stop_name, city, platform_code FROM stops WHERE stop_id=?",
                            (stop_id,)).fetchone()
        if not stop:
            raise HTTPException(status_code=404, detail="Departure stop not found")
        # Upcoming board spans the next seven service dates. Earlier pages are limited to today.
        dates = [today] if before_epoch is not None else [today + timedelta(days=i) for i in range(8)]
        all_rows = []
        for service_date in dates:
            all_rows.extend(
                departure_rows_for_date(conn, service_date, stop_id, route_id, destination, towards_station))
    if before_epoch is not None:
        candidates = [x for x in all_rows if
                      x["departure_epoch"] < before_epoch and x["departure_epoch"] < int(now.timestamp())]
        candidates.sort(key=lambda x: x["departure_epoch"], reverse=True)
        page = candidates[:limit]
        has_more = len(candidates) > limit
        page.sort(key=lambda x: x["departure_epoch"])
        return {"stop": dict(stop), "departures": page, "earlier_available": has_more,
                "next_before_epoch": page[0]["departure_epoch"] if page else None}
    candidates = [x for x in all_rows if x["departure_epoch"] >= int(now.timestamp())]
    candidates.sort(key=lambda x: x["departure_epoch"])
    page = candidates[:limit]
    earlier_exists = any(
        x["departure_epoch"] < int(now.timestamp()) and x["service_date"] == today.isoformat() for x in all_rows)
    return {"stop": dict(stop), "departures": page, "count": len(page),
            "earlier_available": earlier_exists,
            "next_before_epoch": page[0]["departure_epoch"] if page else None,
            "timezone": "Europe/Amsterdam"}


def main() -> None:
    import argparse
    import uvicorn

    parser = argparse.ArgumentParser(
        description="OVapi GTFS departure API. The browser UI is optional."
    )
    parser.add_argument(
        "--build",
        action="store_true",
        help="Download GTFS if needed and rebuild the SQLite database, then start the API.",
    )
    parser.add_argument(
        "--web",
        action="store_true",
        help="Enable the browser UI at / (the API is always enabled).",
    )
    parser.add_argument("--host", default="0.0.0.0", help="Bind address (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8001, help="Port (default: 8001)")
    args = parser.parse_args()

    global WEB_ENABLED
    WEB_ENABLED = args.web

    if args.build:
        # --build explicitly means rebuild, even if a database already exists.
        build_database(force=True)
    elif not DB_FILE.exists():
        parser.error(
            f"Database not found: {DB_FILE}. Run 'python static_parser_app.py --build' first."
        )

    log.info("Starting OVapi API on %s:%s", args.host, args.port)
    if WEB_ENABLED:
        log.info("Browser UI enabled at /")
    else:
        log.info("Browser UI disabled; API only. API documentation: /docs")

    # Pass the app object so the WEB_ENABLED setting is retained (no module re-import).
    uvicorn.run(app, host=args.host, port=args.port, reload=False)
