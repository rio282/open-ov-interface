
import asyncio
import sqlite3
import logging
import threading
import requests

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse
from google.transit import gtfs_realtime_pb2


# ==================================================
# CONFIGURATION
# ==================================================

DB_FILE = "gtfs_line26.db"

BASE_URL = "https://gtfs.ovapi.nl/nl"

TRIP_UPDATES_URL = BASE_URL + "/tripUpdates.pb"
VEHICLE_POSITIONS_URL = BASE_URL + "/vehiclePositions.pb"

TZ = ZoneInfo("Europe/Amsterdam")

REFRESH_SECONDS = 30

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("ovapi")


# ==================================================
# GLOBAL STATE
# ==================================================

trip_updates = {}
vehicle_positions = {}

feed_status = {
    "trip_updates": None,
    "vehicle_positions": None,
    "errors": {}
}

state_lock = threading.Lock()

session = requests.Session()

session.headers.update({
    "User-Agent": "GTFS-Line26-App/1.0"
})


# ==================================================
# DATABASE
# ==================================================

def db_connection():

    conn = sqlite3.connect(DB_FILE, timeout=30)
    conn.row_factory = sqlite3.Row

    return conn


# ==================================================
# ROUTE VALIDATION
# ==================================================

def get_route(route_id):

    with db_connection() as conn:

        route = conn.execute("""
            SELECT *
            FROM routes
            WHERE route_id = ?
            AND route_short_name = '26'
            AND route_type = '0'
        """, (route_id,)).fetchone()

    if not route:
        raise HTTPException(
            status_code=404,
            detail="Tram 26 route not found."
        )

    return dict(route)


# ==================================================
# ACTIVE SERVICES
# ==================================================

def active_services(service_date):

    weekday = service_date.strftime("%A").lower()
    date_string = service_date.strftime("%Y%m%d")

    active = set()

    with db_connection() as conn:

        rows = conn.execute(f"""
            SELECT service_id
            FROM calendar
            WHERE start_date <= ?
            AND end_date >= ?
            AND {weekday} = '1'
        """, (date_string, date_string)).fetchall()

        active.update(row["service_id"] for row in rows)

        exceptions = conn.execute("""
            SELECT service_id, exception_type
            FROM calendar_dates
            WHERE date = ?
        """, (date_string,)).fetchall()

        for row in exceptions:

            if row["exception_type"] == "1":
                active.add(row["service_id"])

            elif row["exception_type"] == "2":
                active.discard(row["service_id"])

    return active


# ==================================================
# TIME CONVERSION
# ==================================================

def gtfs_time(service_date, value):

    if not value:
        return None

    try:

        hours, minutes, seconds = map(int, value.split(":"))

        midnight = datetime.combine(
            service_date,
            datetime.min.time(),
            tzinfo=TZ
        )

        return midnight + timedelta(
            hours=hours,
            minutes=minutes,
            seconds=seconds
        )

    except ValueError:
        return None


def unix_time(value):

    return datetime.fromtimestamp(
        value,
        timezone.utc
    ).astimezone(TZ)


# ==================================================
# DOWNLOAD FEED
# ==================================================

def download_feed(url):

    response = session.get(url, timeout=20)
    response.raise_for_status()

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(response.content)

    if not feed.IsInitialized():
        raise ValueError("Invalid protobuf feed")

    return feed


# ==================================================
# TRIP UPDATES
# ==================================================

def parse_trip_updates(feed):

    result = {}

    for entity in feed.entity:

        if not entity.HasField("trip_update"):
            continue

        update = entity.trip_update
        descriptor = update.trip

        trip_id = descriptor.trip_id

        if not trip_id:
            continue

        stop_updates = {}

        for item in update.stop_time_update:

            def parse_event(event):

                if not event:
                    return None

                return {
                    "time": (
                        unix_time(event.time)
                        if event.HasField("time")
                        else None
                    ),
                    "delay": (
                        event.delay
                        if event.HasField("delay")
                        else None
                    )
                }

            value = {
                "arrival": (
                    parse_event(item.arrival)
                    if item.HasField("arrival")
                    else None
                ),
                "departure": (
                    parse_event(item.departure)
                    if item.HasField("departure")
                    else None
                ),
                "relationship": int(item.schedule_relationship)
            }

            if item.HasField("stop_sequence"):
                stop_updates[
                    ("sequence", int(item.stop_sequence))
                ] = value

            if item.stop_id:
                stop_updates[
                    ("stop_id", item.stop_id)
                ] = value

        result[trip_id] = {

            "route_id": descriptor.route_id,

            "start_date": (
                descriptor.start_date
                if descriptor.HasField("start_date")
                else None
            ),

            "relationship": int(
                descriptor.schedule_relationship
            ),

            "stops": stop_updates
        }

    return result


# ==================================================
# VEHICLE POSITIONS
# ==================================================

def parse_vehicle_positions(feed):

    result = {}

    for entity in feed.entity:

        if not entity.HasField("vehicle"):
            continue

        vehicle = entity.vehicle

        if not vehicle.HasField("trip"):
            continue

        if not vehicle.HasField("position"):
            continue

        trip_id = vehicle.trip.trip_id

        if not trip_id:
            continue

        position = vehicle.position

        result[trip_id] = {

            "vehicle_id": (
                vehicle.vehicle.id
                if vehicle.HasField("vehicle")
                and vehicle.vehicle.HasField("id")
                else None
            ),

            "latitude": position.latitude,
            "longitude": position.longitude,

            "bearing": (
                position.bearing
                if position.HasField("bearing")
                else None
            ),

            "speed": (
                position.speed
                if position.HasField("speed")
                else None
            ),

            "timestamp": (
                unix_time(vehicle.timestamp)
                if vehicle.HasField("timestamp")
                else None
            ),

            "stop_id": (
                vehicle.stop_id
                if vehicle.HasField("stop_id")
                else None
            ),

            "current_stop_sequence": (
                vehicle.current_stop_sequence
                if vehicle.HasField("current_stop_sequence")
                else None
            )
        }

    return result


# ==================================================
# REFRESH FEEDS
# ==================================================

def refresh_one(name, url, parser):

    try:

        feed = download_feed(url)
        parsed = parser(feed)

        with state_lock:

            if name == "trip_updates":
                global trip_updates
                trip_updates = parsed

            else:
                global vehicle_positions
                vehicle_positions = parsed

            feed_status[name] = (
                datetime.now(timezone.utc).isoformat()
            )

            feed_status["errors"].pop(name, None)

        logger.info("%s: %s records", name, len(parsed))

    except Exception as error:

        logger.exception("Feed error: %s", name)

        with state_lock:
            feed_status["errors"][name] = str(error)


async def refresh_loop():

    while True:

        await asyncio.gather(

            asyncio.to_thread(
                refresh_one,
                "trip_updates",
                TRIP_UPDATES_URL,
                parse_trip_updates
            ),

            asyncio.to_thread(
                refresh_one,
                "vehicle_positions",
                VEHICLE_POSITIONS_URL,
                parse_vehicle_positions
            )

        )

        await asyncio.sleep(REFRESH_SECONDS)


# ==================================================
# PREDICTIONS
# ==================================================

def get_prediction(
    trip_id,
    stop_id,
    sequence,
    scheduled,
    event_type="departure"
):

    with state_lock:
        update = trip_updates.get(trip_id)

    if not update:
        return scheduled, None, "scheduled"

    if update["relationship"] in (3, 7):
        return None, None, "cancelled"

    item = update["stops"].get(
        ("sequence", int(sequence))
    )

    if item is None:
        item = update["stops"].get(
            ("stop_id", stop_id)
        )

    if item is None:
        return scheduled, None, "scheduled"

    if item["relationship"] == 1:
        return None, None, "skipped"

    event = item.get(event_type)

    if event is None and event_type == "departure":
        event = item.get("arrival")

    if event is None:
        return scheduled, None, "scheduled"

    if event["time"] is not None:

        predicted = event["time"]

        delay = int(
            (predicted - scheduled).total_seconds()
        )

        return predicted, delay, "realtime"

    if event["delay"] is not None:

        delay = int(event["delay"])

        return (
            scheduled + timedelta(seconds=delay),
            delay,
            "realtime"
        )

    return scheduled, None, "scheduled"


# ==================================================
# DEPARTURES FOR SELECTED ROUTE
# ==================================================

def get_departures(
    route_id,
    stop_id=None,
    direction_id=None,
    limit=100
):

    now = datetime.now(TZ)
    results = []

    for service_date in (
        now.date() - timedelta(days=1),
        now.date()
    ):

        services = active_services(service_date)

        if not services:
            continue

        placeholders = ",".join("?" for _ in services)

        sql = f"""
            SELECT
                t.trip_id,
                t.route_id,
                t.service_id,
                t.direction_id,
                COALESCE(
                    NULLIF(TRIM(t.trip_headsign), ''),
                    (
                        SELECT terminal_stop.stop_name
                        FROM stop_times AS terminal_time
                        JOIN stops AS terminal_stop
                            ON terminal_stop.stop_id = terminal_time.stop_id
                        WHERE terminal_time.trip_id = t.trip_id
                        ORDER BY CAST(terminal_time.stop_sequence AS INTEGER) DESC
                        LIMIT 1
                    )
                ) AS trip_headsign,

                st.stop_id,
                st.stop_sequence,
                st.arrival_time,
                st.departure_time,

                s.stop_name,
                s.stop_lat,
                s.stop_lon

            FROM trips t

            JOIN stop_times st
                ON st.trip_id = t.trip_id

            JOIN stops s
                ON s.stop_id = st.stop_id

            WHERE t.route_id = ?
            AND t.service_id IN ({placeholders})
        """

        params = [route_id] + list(services)

        if stop_id:
            sql += " AND st.stop_id = ?"
            params.append(stop_id)

        if direction_id is not None:
            sql += " AND t.direction_id = ?"
            params.append(str(direction_id))

        sql += " ORDER BY st.departure_time"

        with db_connection() as conn:
            rows = conn.execute(sql, params).fetchall()

        for row in rows:

            scheduled = gtfs_time(
                service_date,
                row["departure_time"]
            )

            if scheduled is None:
                continue

            trip_id = row["trip_id"]

            with state_lock:
                realtime = trip_updates.get(trip_id)

            if (
                realtime
                and realtime["start_date"]
                and realtime["start_date"]
                != service_date.strftime("%Y%m%d")
            ):
                continue

            predicted, delay, status = get_prediction(
                trip_id,
                row["stop_id"],
                row["stop_sequence"],
                scheduled
            )

            if predicted is None:
                continue

            if predicted < now - timedelta(minutes=2):
                continue

            if predicted > now + timedelta(hours=3):
                continue

            with state_lock:
                vehicle = vehicle_positions.get(trip_id)

            if vehicle and vehicle["timestamp"]:
                if vehicle["timestamp"] < now - timedelta(minutes=5):
                    vehicle = None

            results.append({

                "route_id": route_id,
                "trip_id": trip_id,

                "direction_id": row["direction_id"],
                "destination": row["trip_headsign"],

                "stop_id": row["stop_id"],
                "stop_name": row["stop_name"],

                "stop_lat": row["stop_lat"],
                "stop_lon": row["stop_lon"],

                "stop_sequence": row["stop_sequence"],

                "scheduled_departure": scheduled.isoformat(),

                "predicted_departure": predicted.isoformat(),

                "delay_seconds": delay,

                "status": status,

                "realtime": status == "realtime",

                "vehicle": vehicle

            })

    results.sort(
        key=lambda item: item["predicted_departure"]
    )

    return results[:limit]


# ==================================================
# VEHICLES FOR SELECTED ROUTE
# ==================================================

def get_vehicles(route_id):

    with db_connection() as conn:

        rows = conn.execute("""
            SELECT trip_id
            FROM trips
            WHERE route_id = ?
        """, (route_id,)).fetchall()

    allowed_trips = {
        row["trip_id"] for row in rows
    }

    now = datetime.now(TZ)

    with state_lock:
        positions = dict(vehicle_positions)

    result = []

    for trip_id, vehicle in positions.items():

        if trip_id not in allowed_trips:
            continue

        timestamp = vehicle["timestamp"]

        if timestamp and timestamp < now - timedelta(minutes=5):
            continue

        result.append({
            "trip_id": trip_id,
            **vehicle
        })

    return result


# ==================================================
# FASTAPI
# ==================================================

@asynccontextmanager
async def lifespan(app):

    with db_connection() as conn:
        conn.execute("SELECT COUNT(*) FROM routes")

    task = asyncio.create_task(refresh_loop())

    yield

    task.cancel()

    try:
        await task
    except asyncio.CancelledError:
        pass


app = FastAPI(
    title="OVapi Tram 26",
    version="1.0",
    lifespan=lifespan
)


# ==================================================
# ROUTE SELECTOR
# ==================================================

@app.get("/api/routes")
def available_routes():

    with db_connection() as conn:

        rows = conn.execute("""
            SELECT
                route_id,
                agency_id,
                agency_name,
                route_short_name,
                route_long_name,
                route_color,
                route_text_color

            FROM routes

            WHERE route_short_name = '26'
            AND route_type = '0'

            ORDER BY agency_name, route_long_name
        """).fetchall()

    return {
        "count": len(rows),
        "routes": [dict(row) for row in rows]
    }


# ==================================================
# DEPARTURES
# ==================================================

@app.get("/api/departures")
def departures(
    route_id: str = Query(...),
    stop_id: str = Query(None),
    direction_id: str = Query(None),
    limit: int = Query(100, ge=1, le=500)
):

    route = get_route(route_id)

    if stop_id:

        with db_connection() as conn:

            exists = conn.execute("""
                SELECT 1
                FROM stop_times
                WHERE stop_id = ?
                AND trip_id IN (
                    SELECT trip_id FROM trips
                    WHERE route_id = ?
                )
            """, (stop_id, route_id)).fetchone()

        if not exists:
            raise HTTPException(
                status_code=404,
                detail="Stop does not belong to selected route"
            )

    result = get_departures(
        route_id,
        stop_id,
        direction_id,
        limit
    )

    return {
        "route": route,
        "generated_at": datetime.now(TZ).isoformat(),
        "count": len(result),
        "departures": result
    }


# ==================================================
# VEHICLES
# ==================================================

@app.get("/api/vehicles")
def vehicles(route_id: str = Query(...)):

    route = get_route(route_id)

    result = get_vehicles(route_id)

    return {
        "route": route,
        "count": len(result),
        "vehicles": result
    }


# ==================================================
# STOPS
# ==================================================

@app.get("/api/stops")
def stops(route_id: str = Query(...)):

    get_route(route_id)

    with db_connection() as conn:

        rows = conn.execute("""
            SELECT DISTINCT
                s.stop_id,
                s.stop_name,
                s.stop_lat,
                s.stop_lon

            FROM stops s

            JOIN stop_times st
                ON st.stop_id = s.stop_id

            JOIN trips t
                ON t.trip_id = st.trip_id

            WHERE t.route_id = ?

            ORDER BY s.stop_name
        """, (route_id,)).fetchall()

    return {
        "route_id": route_id,
        "count": len(rows),
        "stops": [dict(row) for row in rows]
    }


# ==================================================
# STATUS
# ==================================================

@app.get("/api/status")
def status():

    with state_lock:

        return {
            "trip_updates_count": len(trip_updates),
            "vehicle_positions_count": len(vehicle_positions),
            "feeds": dict(feed_status),
            "refresh_seconds": REFRESH_SECONDS
        }


# ==================================================
# START
# ==================================================

if __name__ == "__main__":

    import uvicorn

    uvicorn.run(
        "live_feed:app",
        host="0.0.0.0",
        port=8000
    )


# ==================================================
# SIMPLE WEB DEPARTURE BOARD
# ==================================================

@app.get("/", response_class=HTMLResponse)
def web_ui():
    return HTMLResponse(r"""
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Tram 26 — Live board</title>
  <style>
    :root { color-scheme: light; font-family: system-ui, -apple-system, Segoe UI, sans-serif; }
    * { box-sizing: border-box; }
    body { margin: 0; background: #f3f5f8; color: #172033; }
    main { width: min(760px, calc(100% - 28px)); margin: 38px auto; }
    header { margin-bottom: 24px; }
    h1 { margin: 0 0 6px; font-size: clamp(26px, 5vw, 36px); }
    .muted { color: #647084; font-size: 14px; }
    .panel { background: white; border: 1px solid #e2e7ef; border-radius: 16px;
             padding: 20px; box-shadow: 0 5px 22px #1720330a; }
    label { display: block; margin: 0 0 7px; font-weight: 650; font-size: 14px; }
    select { width: 100%; padding: 12px; margin: 0 0 16px; border: 1px solid #cbd3df;
             border-radius: 9px; background: white; color: #172033; font: inherit; }
    .board-head { display:flex; justify-content:space-between; align-items:center;
                  gap:12px; margin: 24px 2px 12px; }
    h2 { font-size: 19px; margin: 0; }
    #updated { text-align:right; }
    .tram { display:flex; align-items:center; gap:16px; padding:16px;
            background:white; border:1px solid #e2e7ef; border-radius:13px;
            margin-bottom:10px; }
    .route { display:grid; place-items:center; width:48px; height:48px; flex:none;
             border-radius:12px; background:#087f65; color:white; font-weight:800;
             font-size:18px; }
    .details { min-width:0; flex:1; }
    .destination { font-weight:750; font-size:17px; overflow-wrap:anywhere; }
    .sub { color:#647084; font-size:13px; margin-top:3px; }
    .time { text-align:right; flex:none; }
    .clock { font-size:22px; font-weight:800; white-space:nowrap; }
    .countdown { color:#647084; font-size:13px; white-space:nowrap; }
    .status { font-size:12px; color:#087f65; margin-top:3px; }
    .empty { padding:24px; text-align:center; color:#647084; background:white;
             border:1px dashed #cbd3df; border-radius:13px; }
    #message { min-height:20px; margin-top:8px; color:#a33b32; font-size:13px; }
    @media (max-width:480px) {
      main { margin-top:22px; }
      .panel { padding:16px; }
      .tram { gap:10px; padding:12px; }
      .route { width:40px; height:40px; }
      .clock { font-size:19px; }
    }
  </style>
</head>
<body>
<main>
  <header>
    <h1>Tram 26 live board</h1>
    <div class="muted">Choose a tram 26 route and stop to see the next three trams, in all directions.</div>
  </header>

  <section class="panel">
    <label for="route">Tram 26 route / operator</label>
    <select id="route"><option value="">Loading routes…</option></select>
    <label for="stop">Stop</label>
    <select id="stop" disabled><option value="">Choose a route first</option></select>
    <div id="message" role="status"></div>
  </section>

  <div class="board-head">
    <h2 id="boardTitle">Next trams</h2>
    <div class="muted" id="updated">Waiting for stop selection</div>
  </div>
  <section id="results" aria-live="polite">
    <div class="empty">Select a route and stop to load live arrivals.</div>
  </section>
</main>
<script>
const routeSelect = document.getElementById('route');
const stopSelect = document.getElementById('stop');
const results = document.getElementById('results');
const message = document.getElementById('message');
const updated = document.getElementById('updated');
const boardTitle = document.getElementById('boardTitle');
let refreshTimer = null;
let currentItems = [];

function showMessage(text) { message.textContent = text || ''; }

async function getJSON(url) {
  const response = await fetch(url, { cache: 'no-store' });
  if (!response.ok) {
    let detail = `Request failed (${response.status})`;
    try { const body = await response.json(); detail = body.detail || detail; } catch (_) {}
    throw new Error(detail);
  }
  return response.json();
}

async function loadRoutes() {
  try {
    const data = await getJSON('/api/routes');
    routeSelect.innerHTML = '<option value="">Select a route…</option>';
    for (const route of data.routes) {
      const option = document.createElement('option');
      option.value = route.route_id;
      const operator = route.agency_name || route.agency_id || 'Operator unknown';
      const name = route.route_long_name || 'Tram 26';
      option.textContent = `${operator} — ${name} (${route.route_id})`;
      routeSelect.appendChild(option);
    }
    if (!data.routes.length) showMessage('No tram 26 routes were found in the database.');
  } catch (error) {
    showMessage(`Could not load routes: ${error.message}`);
    routeSelect.innerHTML = '<option value="">Could not load routes</option>';
  }
}

async function loadStops() {
  stopSelect.disabled = true;
  stopSelect.innerHTML = '<option value="">Loading stops…</option>';
  results.innerHTML = '<div class="empty">Choose a stop to see the next trams.</div>';
  updated.textContent = '';
  showMessage('');
  if (refreshTimer) clearInterval(refreshTimer);

  if (!routeSelect.value) {
    stopSelect.innerHTML = '<option value="">Choose a route first</option>';
    return;
  }
  try {
    const data = await getJSON(`/api/stops?route_id=${encodeURIComponent(routeSelect.value)}`);
    stopSelect.innerHTML = '<option value="">Select a stop…</option>';
    for (const stop of data.stops) {
      const option = document.createElement('option');
      option.value = stop.stop_id;
      option.textContent = stop.stop_name + (stop.stop_id ? ` (${stop.stop_id})` : '');
      stopSelect.appendChild(option);
    }
    stopSelect.disabled = false;
    if (!data.stops.length) showMessage('No stops found for this route.');
  } catch (error) {
    stopSelect.innerHTML = '<option value="">Could not load stops</option>';
    showMessage(`Could not load stops: ${error.message}`);
  }
}

function renderItems(items) {
  currentItems = items || [];
  if (!currentItems.length) {
    results.innerHTML = '<div class="empty">No incoming trams found for this stop in the next three hours.</div>';
    return;
  }
  results.innerHTML = '';
  for (const item of currentItems) {
    const predicted = new Date(item.predicted_departure);
    const scheduled = new Date(item.scheduled_departure);
    const seconds = Math.max(0, Math.round((predicted - new Date()) / 1000));
    const mins = Math.floor(seconds / 60);
    const countdown = mins <= 0 ? 'Due now' : `In ${mins} min`;
    const clock = predicted.toLocaleTimeString([], {hour:'2-digit', minute:'2-digit'});
    const delay = item.delay_seconds == null ? '' :
      (item.delay_seconds > 30 ? ` · ${Math.round(item.delay_seconds / 60)} min delayed` :
       item.delay_seconds < -30 ? ` · ${Math.round(Math.abs(item.delay_seconds) / 60)} min early` : '');
    const destination = item.destination || 'Destination unavailable';
    const card = document.createElement('article');
    card.className = 'tram';
    card.innerHTML = `
      <div class="route">26</div>
      <div class="details">
        <div class="destination"></div>
        <div class="sub"></div>
        <div class="status"></div>
      </div>
      <div class="time">
        <div class="clock"></div>
        <div class="countdown"></div>
      </div>`;
    card.querySelector('.destination').textContent = `Towards ${destination}`;
    card.querySelector('.sub').textContent = `Tram 26${delay}`;
    card.querySelector('.status').textContent =
      item.status === 'realtime' ? 'Live prediction' :
      item.status === 'cancelled' ? 'Cancelled' : 'Scheduled time';
    card.querySelector('.clock').textContent = clock;
    card.querySelector('.countdown').textContent = countdown;
    results.appendChild(card);
  }
}

async function loadNextTrams() {
  if (!routeSelect.value || !stopSelect.value) return;
  try {
    const params = new URLSearchParams({
      route_id: routeSelect.value,
      stop_id: stopSelect.value
    });
    const data = await getJSON(`/api/next-trams?${params}`);
    renderItems(data.departures);
    boardTitle.textContent = `Next trams — ${data.stop_name}`;
    updated.textContent = `Updated ${new Date(data.generated_at).toLocaleTimeString([], {hour:'2-digit', minute:'2-digit', second:'2-digit'})}`;
    showMessage('');
  } catch (error) {
    showMessage(`Could not load arrivals: ${error.message}`);
  }
}

routeSelect.addEventListener('change', loadStops);
stopSelect.addEventListener('change', () => {
  if (refreshTimer) clearInterval(refreshTimer);
  loadNextTrams();
  refreshTimer = setInterval(loadNextTrams, 10000);
});

loadRoutes();
</script>
</body>
</html>
""")


@app.get("/api/next-trams")
def next_trams(
    route_id: str = Query(...),
    stop_id: str = Query(...)
):
    route = get_route(route_id)

    with db_connection() as conn:
        stop = conn.execute("""
            SELECT DISTINCT s.stop_id, s.stop_name
            FROM stops s
            JOIN stop_times st ON st.stop_id = s.stop_id
            JOIN trips t ON t.trip_id = st.trip_id
            WHERE s.stop_id = ? AND t.route_id = ?
            LIMIT 1
        """, (stop_id, route_id)).fetchone()

    if not stop:
        raise HTTPException(
            status_code=404,
            detail="Stop does not belong to selected tram 26 route."
        )

    # No direction_id filter: departures from every direction are included.
    departures_result = get_departures(
        route_id=route_id,
        stop_id=stop_id,
        direction_id=None,
        limit=100
    )

    return {
        "route": route,
        "stop_id": stop_id,
        "stop_name": stop["stop_name"],
        "generated_at": datetime.now(TZ).isoformat(),
        "count": min(3, len(departures_result)),
        "departures": departures_result[:3]
    }

