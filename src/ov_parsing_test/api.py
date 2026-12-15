"""OVapi FastAPI application and endpoints."""
import logging
import sqlite3
from datetime import datetime, date, timedelta
from pathlib import Path
from threading import Lock
from typing import Optional
from zoneinfo import ZoneInfo

from fastapi import FastAPI, Query, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

try:
    from .realtime import trip_updates
except ImportError:
    from realtime import trip_updates

BASE_DIR = Path(__file__).resolve().parent
RESOURCES_DIR = BASE_DIR / "resources"
ASSETS_DIR = BASE_DIR / "assets"
DB_FILE = RESOURCES_DIR / "gtfs_nl.db"
_TRIP_ENDS_READY = False
_TRIP_ENDS_LOCK = Lock()
WEB_ENABLED = False
AMSTERDAM_TZ = ZoneInfo("Europe/Amsterdam")
MODE_NAMES = {0: "Tram", 1: "Metro", 2: "Rail", 3: "Bus", 4: "Ferry", 5: "Cable tram", 6: "Gondola", 7: "Funicular"}
log = logging.getLogger("ovapi.api")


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
                          ON last.trip_id = st.trip_id AND last.max_sequence = st.stop_sequence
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


app = FastAPI(title="OVapi Departure Search", version="4.1")
app.mount(
    "/assets",
    StaticFiles(directory=ASSETS_DIR),
    name="assets"
)


@app.on_event("startup")
def start_trip_updates():
    trip_updates.start()


@app.on_event("shutdown")
def stop_trip_updates():
    trip_updates.stop()


@app.get("/api/realtime/status")
def realtime_status():
    return trip_updates.status()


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
    html_path = ASSETS_DIR / "index.html"
    if not html_path.exists():
        raise HTTPException(status_code=500, detail="assets/index.html is missing")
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
                           terminal_stop.stop_id AS towards_stop_id,
                           terminal_stop.stop_name AS towards_station,
                           t.direction_id AS direction_id,
                           COUNT(*) AS trip_count
                    FROM stop_times current_st
                    JOIN trips t ON t.trip_id=current_st.trip_id
                    JOIN trip_ends te ON te.trip_id=current_st.trip_id
                    JOIN stops terminal_stop ON terminal_stop.stop_id=te.stop_id
                    WHERE current_st.stop_id IN ({placeholders})
                      AND terminal_stop.stop_name IS NOT NULL
                      AND TRIM(terminal_stop.stop_name) <> ''
                    GROUP BY current_st.stop_id, terminal_stop.stop_id, terminal_stop.stop_name, t.direction_id
                )
                SELECT stop_id, towards_stop_id, towards_station, direction_id
                FROM (
                    SELECT stop_id, towards_stop_id, towards_station, direction_id,
                           ROW_NUMBER() OVER (
                               PARTITION BY stop_id
                               ORDER BY trip_count DESC, direction_id, towards_station COLLATE NOCASE, towards_stop_id
                           ) AS rn
                    FROM terminal_counts
                )
                WHERE rn=1
            """, stop_ids).fetchall()
            directions = {
                r["stop_id"]: {"towards_stop_id": r["towards_stop_id"], "towards_station": r["towards_station"],
                               "direction_id": r["direction_id"]} for r in direction_rows}
        else:
            directions = {}
    result_stops = []
    for row in rows:
        item = dict(row)
        direction = directions.get(item["stop_id"], {})
        item["towards_stop_id"] = direction.get("towards_stop_id")
        item["towards_station"] = direction.get("towards_station")
        item["direction_id"] = direction.get("direction_id")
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
                            towards_station: Optional[str], towards_stop_id: Optional[str],
                            direction_id: Optional[str]):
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
    if direction_id is not None:
        # GTFS direction_id is a feed-defined direction code (commonly 0/1).
        # It avoids coupling clients to a terminal station name or stop ID.
        extra += " AND t.direction_id=?"
        filters.append(direction_id)
    elif towards_stop_id:
        # Legacy compatibility for clients using terminal stop IDs.
        extra += " AND te.stop_id=?"
        filters.append(towards_stop_id)
    elif towards_station:
        # Backwards compatibility for older clients; prefer towards_stop_id.
        extra += " AND final_stop.stop_name=?"
        filters.append(towards_station)
    sql = f"""{trip_end_cte()}
        SELECT st.departure_time, st.arrival_time, st.stop_sequence, st.stop_id,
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
        # Overlay the current GTFS-Realtime prediction without changing the
        # underlying static timetable or its scheduled departure timestamp.
        realtime = trip_updates.lookup(
            item["trip_id"], item["service_date"], int(item["stop_sequence"]), item.get("stop_id", "")
        )
        item["realtime"] = False
        item["realtime_status"] = "scheduled_only"
        item["scheduled_departure_epoch"] = item["departure_epoch"]
        item["scheduled_departure_time_display"] = item["departure_time_display"]
        item["expected_departure_epoch"] = None
        item["expected_departure_time_display"] = None
        item["delay_seconds"] = None
        if realtime:
            item["realtime"] = not realtime.get("no_data", False)
            if realtime.get("cancelled"):
                item["realtime_status"] = "cancelled"
            elif realtime.get("skipped"):
                item["realtime_status"] = "skipped"
            elif realtime.get("no_data"):
                item["realtime_status"] = "no_data"
            else:
                expected = realtime.get("expected_epoch")
                delay = realtime.get("delay_seconds")
                if expected is None and delay is not None:
                    expected = item["departure_epoch"] + int(delay)
                if expected is not None:
                    expected_dt = datetime.fromtimestamp(int(expected), AMSTERDAM_TZ)
                    item["expected_departure_epoch"] = int(expected)
                    item["expected_departure_time_display"] = expected_dt.strftime("%H:%M")
                    item["delay_seconds"] = int(expected) - item["departure_epoch"]
                    item["realtime"] = True
                    item["realtime_status"] = "updated"
                elif not realtime.get("cancelled") and not realtime.get("skipped"):
                    item["realtime_status"] = "no_prediction"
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
        towards_stop_id: Optional[str] = None,
        direction_id: Optional[str] = None,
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
            all_rows.extend(departure_rows_for_date(conn, service_date, stop_id, route_id, destination, towards_station,
                                                    towards_stop_id, direction_id))
    if before_epoch is not None:
        candidates = [x for x in all_rows if
                      x["departure_epoch"] < before_epoch and x["departure_epoch"] < int(now.timestamp())]
        candidates.sort(key=lambda x: x["departure_epoch"], reverse=True)
        page = candidates[:limit]
        has_more = len(candidates) > limit
        page.sort(key=lambda x: x["departure_epoch"])
        return {"stop": dict(stop), "departures": page, "earlier_available": has_more,
                "next_before_epoch": page[0]["departure_epoch"] if page else None,
                "realtime": trip_updates.status()}
    candidates = [x for x in all_rows if x["departure_epoch"] >= int(now.timestamp())]
    candidates.sort(key=lambda x: x["departure_epoch"])
    page = candidates[:limit]
    earlier_exists = any(
        x["departure_epoch"] < int(now.timestamp()) and x["service_date"] == today.isoformat() for x in all_rows)
    return {"stop": dict(stop), "departures": page, "count": len(page),
            "earlier_available": earlier_exists,
            "next_before_epoch": page[0]["departure_epoch"] if page else None,
            "timezone": "Europe/Amsterdam", "realtime": trip_updates.status()}


@app.get("/api/concise/departures")
def concise_departures(
        stop_id: str = Query(..., min_length=1),
        direction_id: int = Query(...),
):
    """
    Return the next three departures for a stop and GTFS direction.
    Includes scheduled and real-time departure information.
    """

    now = datetime.now(AMSTERDAM_TZ)
    now_epoch = int(now.timestamp())
    today = now.date()

    with db_conn() as conn:

        # Verify that the requested stop exists.
        stop = conn.execute(
            """
            SELECT stop_id, stop_name, city, platform_code
            FROM stops
            WHERE stop_id = ?
            """,
            (stop_id,)
        ).fetchone()

        if not stop:
            raise HTTPException(
                status_code=404,
                detail="Departure stop not found"
            )

        # Search today and the following seven service dates.
        all_rows = []

        for day_offset in range(8):
            service_date = today + timedelta(days=day_offset)

            all_rows.extend(
                departure_rows_for_date(
                    conn=conn,
                    service_date=service_date,
                    stop_id=stop_id,
                    route_id=None,
                    destination=None,
                    towards_station=None,
                    towards_stop_id=None,
                    direction_id=str(direction_id)
                )
            )

    # Keep upcoming departures, including cancelled services,
    # so the device can display cancellations.
    upcoming = [
        item for item in all_rows
        if item["departure_epoch"] >= now_epoch
    ]

    # Sort using the scheduled timetable.
    upcoming.sort(
        key=lambda item: item["departure_epoch"]
    )

    # Return only the next three.
    selected = upcoming[:3]

    results = []

    for item in selected:
        cancelled = item["realtime_status"] == "cancelled"

        results.append({
            "destination": item["destination"],
            "scheduled_epoch": item["scheduled_departure_epoch"],
            "expected_epoch": item["expected_departure_epoch"],
            "delay_seconds": item["delay_seconds"],
            "realtime": item["realtime"],
            "realtime_status": item["realtime_status"],
            "cancelled": cancelled
        })

    # Determine whether the real-time feed has refreshed recently.
    realtime_status = trip_updates.status()

    last_success_age = realtime_status.get(
        "last_success_age_seconds"
    )

    realtime_available = (
            last_success_age is not None
            and last_success_age < 180
    )

    return {
        "stop_id": stop_id,
        "direction_id": direction_id,
        "generated_at": now_epoch,
        "realtime_available": realtime_available,
        "departures": results
    }


@app.get("/api/realtime/status")
def realtime_status():
    return trip_updates.status()
