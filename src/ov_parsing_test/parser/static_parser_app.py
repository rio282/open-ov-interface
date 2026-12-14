import csv
import io
import os
import sqlite3
import zipfile
import logging
from pathlib import Path
from typing import Optional

import requests
from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse
from contextlib import asynccontextmanager

# Nationwide OVapi GTFS importer + searchable web UI.
BASE_DIR = Path(__file__).resolve().parent
GTFS_URL = "https://gtfs.ovapi.nl/nl/gtfs-nl.zip"
ZIP_FILE = BASE_DIR / "gtfs-nl.zip"
DB_FILE = BASE_DIR / "gtfs_nl.db"
CITY_OVERRIDES_FILE = BASE_DIR / "stop_city_overrides.csv"
USER_AGENT = "OVapi-GTFS-Explorer/1.0 (local personal project)"
BATCH_SIZE = 20000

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
                    route_count += len(batch); batch.clear()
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
                    trip_count += len(batch); batch.clear()
            if batch:
                conn.executemany("INSERT OR REPLACE INTO trips VALUES (?,?,?,?,?,?,?)", batch)
                trip_count += len(batch)
            log.info("Imported %s trips", trip_count)

            log.info("Importing all stops...")
            batch, stop_count = [], 0
            for row in rows_from_zip(archive, "stops.txt") or []:
                batch.append((row.get("stop_id", ""), row.get("stop_code", ""), row.get("stop_name", ""),
                              row.get("stop_desc", ""), safe_float(row.get("stop_lat")), safe_float(row.get("stop_lon")),
                              row.get("zone_id", ""), row.get("location_type", ""), row.get("parent_station", ""),
                              row.get("platform_code", ""), get_city_field(row)))
                if len(batch) >= BATCH_SIZE:
                    conn.executemany("INSERT OR REPLACE INTO stops VALUES (?,?,?,?,?,?,?,?,?,?,?)", batch)
                    stop_count += len(batch); batch.clear()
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
                    stop_time_count += len(batch); batch.clear()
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
                    "service_id", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday", "start_date", "end_date")))
            if batch:
                conn.executemany("INSERT OR REPLACE INTO calendar VALUES (?,?,?,?,?,?,?,?,?,?)", batch)

            batch, calendar_date_count = [], 0
            for row in rows_from_zip(archive, "calendar_dates.txt") or []:
                batch.append((row.get("service_id", ""), row.get("date", ""), row.get("exception_type", "")))
                if len(batch) >= BATCH_SIZE:
                    conn.executemany("INSERT INTO calendar_dates VALUES (?,?,?)", batch)
                    calendar_date_count += len(batch); batch.clear()
            if batch:
                conn.executemany("INSERT INTO calendar_dates VALUES (?,?,?)", batch)
                calendar_date_count += len(batch)
            log.info("Imported %s calendar-date exceptions", calendar_date_count)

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


def db_conn():
    if not DB_FILE.exists():
        raise RuntimeError(f"Database not found: {DB_FILE}. Run: python static_parser_app.py --rebuild")
    conn = sqlite3.connect(DB_FILE, timeout=60)
    conn.row_factory = sqlite3.Row
    return conn


@asynccontextmanager
async def lifespan(app):
    yield

app = FastAPI(title="OVapi GTFS Search", version="1.0", lifespan=lifespan)

HTML = r'''<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>OVapi route search</title>
<style>
:root{color-scheme:dark;font-family:Inter,system-ui,Arial,sans-serif;background:#10151d;color:#e8edf5}*{box-sizing:border-box}body{margin:0;padding:32px 16px;background:linear-gradient(145deg,#10151d,#172333);min-height:100vh}.wrap{max-width:1050px;margin:auto}.panel{background:#1b2635;border:1px solid #344357;border-radius:16px;padding:24px;box-shadow:0 12px 40px #0003}h1{margin:0 0 8px;font-size:26px}.sub{color:#aab8ca;margin:0 0 24px}.filters{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:14px}label{display:block;color:#b8c5d6;font-size:13px;margin:0 0 7px}input,select{width:100%;padding:12px;border-radius:9px;border:1px solid #46576c;background:#111b28;color:#f3f6fa;font-size:15px}button{margin-top:16px;padding:12px 18px;border:0;border-radius:9px;background:#60a5fa;color:#081321;font-weight:700;font-size:15px;cursor:pointer}button:disabled{opacity:.5}.meta{color:#aab8ca;margin:18px 0 10px}.result{border-top:1px solid #344357;padding:15px 2px;display:grid;grid-template-columns:100px 1fr 1fr;gap:12px;align-items:center}.number{font-size:20px;font-weight:800}.muted{color:#aab8ca;font-size:13px}.dest{font-weight:650}.empty{padding:24px 4px;color:#aab8ca}.error{color:#fca5a5}.tag{display:inline-block;border:1px solid #46576c;border-radius:99px;padding:3px 8px;font-size:12px;color:#c5d3e4;margin-left:6px}@media(max-width:700px){.filters{grid-template-columns:1fr}.result{grid-template-columns:70px 1fr}.result .city{grid-column:2}}
</style></head><body><main class="wrap"><section class="panel"><h1>OVapi route search</h1><p class="sub">Find public transport routes by line number, destination and city.</p>
<div class="filters"><div><label for="number">Line number</label><input id="number" placeholder="e.g. 26"></div><div><label for="destination">End destination</label><input id="destination" placeholder="e.g. Amsterdam Centraal"></div><div><label for="city">City</label><select id="city"><option value="">All cities / not specified</option></select></div></div>
<button id="search">Search routes</button><div id="meta" class="meta">Enter one or more search filters.</div><div id="results"></div></section></main>
<script>
const city=document.getElementById('city'), results=document.getElementById('results'), meta=document.getElementById('meta');
async function loadCities(){try{const r=await fetch('/api/cities');const d=await r.json();for(const c of d.cities){const o=document.createElement('option');o.value=c.city;o.textContent=`${c.city} (${c.stop_count} stops)`;city.appendChild(o)}}catch(e){meta.textContent='Could not load cities: '+e}}
function esc(s){return String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
async function search(){const p=new URLSearchParams();const n=document.getElementById('number').value.trim(),d=document.getElementById('destination').value.trim();if(n)p.set('number',n);if(d)p.set('destination',d);if(city.value)p.set('city',city.value);meta.textContent='Searching…';results.innerHTML='';try{const r=await fetch('/api/search?'+p);if(!r.ok)throw new Error((await r.json()).detail||r.statusText);const data=await r.json();meta.textContent=`${data.count} matching route/destination combinations`;if(!data.results.length){results.innerHTML='<div class="empty">No matches. Try a broader search.</div>';return}results.innerHTML=data.results.map(x=>`<div class="result"><div class="number">${esc(x.route_number||'—')}<span class="tag">${esc(x.mode)}</span></div><div><div class="dest">${esc(x.destination||'Destination not listed')}</div><div class="muted">${esc(x.agency_name||'Unknown operator')} · ${esc(x.route_long_name||'')}</div></div><div class="city"><div>${esc(x.city||'City not assigned')}</div><div class="muted">${esc(x.city_stop_name||'')}</div></div></div>`).join('')}catch(e){meta.innerHTML='<span class="error">'+esc(e.message)+'</span>'}}
document.getElementById('search').addEventListener('click',search);for(const id of ['number','destination'])document.getElementById(id).addEventListener('keydown',e=>{if(e.key==='Enter')search()});loadCities();
</script></body></html>'''


@app.get("/", response_class=HTMLResponse)
def home():
    return HTML


@app.get("/api/cities")
def cities():
    with db_conn() as conn:
        rows = conn.execute("SELECT city, COUNT(*) AS stop_count FROM stops WHERE city IS NOT NULL AND TRIM(city)<>'' GROUP BY city ORDER BY city").fetchall()
    return {"count": len(rows), "cities": [dict(r) for r in rows]}


@app.get("/api/search")
def search_routes(
    number: Optional[str] = Query(None, description="Route/line number"),
    destination: Optional[str] = Query(None, description="Trip headsign or final stop"),
    city: Optional[str] = Query(None, description="City assigned to a stop"),
    limit: int = Query(250, ge=1, le=1000),
):
    if not any((number and number.strip(), destination and destination.strip(), city and city.strip())):
        return {"count": 0, "results": [], "message": "Provide at least one filter."}
    conditions, params = [], []
    if number and number.strip():
        conditions.append("r.route_short_name LIKE ?")
        params.append(f"%{number.strip()}%")
    if destination and destination.strip():
        conditions.append("(COALESCE(NULLIF(t.trip_headsign,''), final_stop.stop_name) LIKE ?)")
        params.append(f"%{destination.strip()}%")
    if city and city.strip():
        conditions.append("EXISTS (SELECT 1 FROM stop_times city_st JOIN stops city_s ON city_s.stop_id=city_st.stop_id WHERE city_st.trip_id=t.trip_id AND city_s.city=?)")
        params.append(city.strip())

    sql = f"""
        WITH trip_end AS (
            SELECT trip_id, stop_id,
                   ROW_NUMBER() OVER (PARTITION BY trip_id ORDER BY stop_sequence DESC) AS rn
            FROM stop_times
        )
        SELECT r.route_id, r.route_short_name AS route_number, r.route_long_name,
               r.route_type, r.agency_name, t.trip_id,
               COALESCE(NULLIF(t.trip_headsign,''), final_stop.stop_name, '') AS destination,
               city_pick.city AS city, city_pick.stop_name AS city_stop_name
        FROM trips t
        JOIN routes r ON r.route_id=t.route_id
        LEFT JOIN trip_end te ON te.trip_id=t.trip_id AND te.rn=1
        LEFT JOIN stops final_stop ON final_stop.stop_id=te.stop_id
        LEFT JOIN (
            SELECT trip_id, city, stop_name,
                   ROW_NUMBER() OVER (PARTITION BY trip_id ORDER BY stop_sequence) AS rn
            FROM stop_times JOIN stops USING(stop_id)
            WHERE city IS NOT NULL AND TRIM(city)<>''
        ) city_pick ON city_pick.trip_id=t.trip_id AND city_pick.rn=1
        WHERE {' AND '.join(conditions)}
        GROUP BY r.route_id, t.trip_id
        ORDER BY r.route_short_name, destination, city
        LIMIT ?
    """
    params.append(limit)
    with db_conn() as conn:
        rows = conn.execute(sql, params).fetchall()
    results = []
    for row in rows:
        item = dict(row)
        try:
            rt = int(item.get("route_type") or -1)
        except (TypeError, ValueError):
            rt = -1
        item["mode"] = {0: "Tram", 1: "Metro", 2: "Rail", 3: "Bus", 4: "Ferry", 5: "Cable tram", 6: "Gondola", 7: "Funicular"}.get(rt, f"Type {rt}")
        results.append(item)
    return {"count": len(results), "results": results, "limit": limit}


@app.get("/api/route/{route_id}/destinations")
def route_destinations(route_id: str):
    with db_conn() as conn:
        route = conn.execute("SELECT route_id, route_short_name, route_long_name, agency_name FROM routes WHERE route_id=?", (route_id,)).fetchone()
        if not route:
            return {"error": "Route not found"}
        rows = conn.execute("""
            SELECT COALESCE(NULLIF(t.trip_headsign,''), last_stop.stop_name, '') AS destination,
                   COUNT(DISTINCT t.trip_id) AS trip_count
            FROM trips t
            LEFT JOIN (SELECT trip_id, stop_id, ROW_NUMBER() OVER(PARTITION BY trip_id ORDER BY stop_sequence DESC) rn FROM stop_times) e
              ON e.trip_id=t.trip_id AND e.rn=1
            LEFT JOIN stops last_stop ON last_stop.stop_id=e.stop_id
            WHERE t.route_id=?
            GROUP BY destination ORDER BY destination
        """, (route_id,)).fetchall()
    return {"route": dict(route), "destinations": [dict(r) for r in rows]}


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Build nationwide OVapi GTFS database and run its search UI")
    parser.add_argument("--rebuild", action="store_true", help="Rebuild the database from the GTFS ZIP")
    parser.add_argument("--import-only", action="store_true", help="Build database and exit without starting web server")
    args = parser.parse_args()
    build_database(force=args.rebuild)
    if not args.import_only:
        import uvicorn
        uvicorn.run("static_parser_app:app", host="0.0.0.0", port=8001, reload=False)
