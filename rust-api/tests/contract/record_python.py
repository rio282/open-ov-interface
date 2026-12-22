"""Record the original Python API's behaviour as fixtures for the Rust tests.

Runs the *unmodified* code in ../api against a small synthetic GTFS feed with a
frozen clock. Nothing is written inside ../api and no network access is made.

    ../api/.venv/Scripts/python.exe -B tests/contract/record_python.py
"""
import asyncio
import io
import json
import os
import sys
import tempfile
import types
import zipfile
from datetime import datetime
from pathlib import Path

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
FIXTURES = HERE.parent / "fixtures"
sys.path.insert(0, str(HERE.parents[2] / "api" / "src"))

from google.transit import gtfs_realtime_pb2 as pb  # noqa: E402
from open_ov_interface import api, builder, realtime  # noqa: E402


# --------------------------------------------------------------- GTFS feed
def gtfs_files() -> dict[str, str]:
    trips, times = [], []

    def trip(tid, route, service, direction, headsign, stops):
        trips.append(f"{route},{service},{tid},{headsign},,{direction},")
        for seq, (stop, clock, pickup) in enumerate(stops, start=1):
            times.append(f"{tid},{seq},{stop},{clock},{clock},{pickup},0")

    for n in range(6 * 60, 24 * 60, 45):  # regular daily bus, both directions
        a, b = f"{n // 60:02d}:{n % 60:02d}:00", f"{(n + 9) // 60:02d}:{(n + 9) % 60:02d}:00"
        trip(f"day-{n}", "R1", "WEEK", 0, "Noord", [("S1", a, 0), ("S2", b, 0), ("S3", b, 1)])
        trip(f"back-{n}", "R1", "DAILY", 1, "", [("S3", a, 0), ("S1", b, 0), ("S4", b, 1)])
    trip("tie", "R3", "DAILY", 0, "Zuid", [("S1", "12:45:00", ""), ("S4", "12:50:00", 1)])
    trip("night1", "R1", "DAILY", 0, "Noord", [("S1", "24:20:00", 0), ("S3", "24:40:00", 1)])
    trip("night2", "R3", "DAILY", 0, "Zuid", [("S1", "26:30:00", 0), ("S4", "26:50:00", 1)])
    trip("night3", "R3", "DAILY", 0, "Zuid", [("S1", "27:30:00", 0), ("S4", "27:50:00", 1)])
    trip("early", "R1", "DAILY", 0, "Noord", [("S1", "02:30:00", 0), ("S3", "02:50:00", 1)])
    trip("extra", "R4", "XTRA", 0, '"Special, event"', [("S1", "13:01:30", 2), ("S5", "13:20:00", 1)])
    trip("typeless", "R5", "XTRA", "", "Anders", [("S1", "13:02:00", 3), ("S5", "13:20:00", 1)])
    trip("alight", "R2", "DAILY", 0, "Centraal", [("S5", "12:10:00", 0), ("S1", "12:20:00", 1)])
    trip("rail", "R2", "DAILY", 1, "Centraal", [("S6", "12:10:00", 0), ("S5", "12:40:00", 1)])
    times += ["day-360,oops,S1,06:00:00,06:00:00,0,0", ""]  # bad sequence and blank line
    return {
        "agency.txt": "agency_id,agency_name\nA1,Testbus \nNS,NS\n",
        "routes.txt": "\ufeffroute_id,agency_id,route_short_name,route_long_name,route_desc,route_type,"
                      "route_color,route_text_color\n"
                      "R1,A1,1,Station - Noord,,3,FF0000,FFFFFF\nR2,NS,Sprinter,,,2,,\n"
                      "R3,A1,t2,Tramlijn,,0,,\nR4,ZZ,9,Event,,700,,\nR5,A1,X,,,,,\n",
        "trips.txt": "route_id,service_id,trip_id,trip_headsign,trip_short_name,direction_id,shape_id\n"
                     + "\n".join(trips) + "\n",
        "stops.txt": "stop_id,stop_code,stop_name,stop_lat,stop_lon,location_type,parent_station,platform_code\n"
                     'S1,1001,"Centrum, Station",52.1,5.1,0,P1,A\nS2,1002,"Centrum, Markt",52.2,5.2,0,,\n'
                     'S3,1003,"Noord, Eindpunt",bad,,0,,\nS4,1004,"Zuid, 100% Plein",52.4,5.4,,,\n'
                     'S5,1005,"Köln, Süd",50.9,6.9,0,,2\nS6,,Utrecht Centraal,52.0,5.1,0,,14b\n'
                     "S7,1007,Lonely Stop,52.0,5.1\nP1,,Centrum Station,52.1,5.1,1,,\n",
        "stop_times.txt": "trip_id,stop_sequence,stop_id,arrival_time,departure_time,pickup_type,drop_off_type\n"
                          + "\n".join(times) + "\n",
        "calendar.txt": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                        "WEEK,1,1,1,1,1,0,0,20261201,20271231\nDAILY,1,1,1,1,1,1,1,20261201,20271231\n",
        "calendar_dates.txt": "service_id,date,exception_type\nWEEK,20261225,2\nXTRA,20261222,1\n"
                              "XTRA,20261224,1\nWEEK,20261226,1\n",
    }


# ----------------------------------------------------------- realtime feed
def feed(today: str) -> bytes:
    f = pb.FeedMessage()
    f.header.gtfs_realtime_version = "2.0"

    def update(tid, date=today, relationship=0):
        e = f.entity.add()
        e.id = str(len(f.entity))
        e.trip_update.trip.trip_id = tid
        if date:
            e.trip_update.trip.start_date = date
        if relationship:
            e.trip_update.trip.schedule_relationship = relationship
        return e.trip_update

    def stop(tu, seq=None, stop_id=None, dep_delay=None, dep_time=None, arr_delay=None, rel=0):
        s = tu.stop_time_update.add()
        if seq is not None: s.stop_sequence = seq
        if stop_id: s.stop_id = stop_id
        if dep_delay is not None: s.departure.delay = dep_delay
        if dep_time is not None: s.departure.time = dep_time
        if arr_delay is not None: s.arrival.delay = arr_delay
        if rel: s.schedule_relationship = rel

    base = int(datetime(2026, 12, 22, 13, 30, tzinfo=api.AMSTERDAM_TZ).timestamp())
    stop(update("day-810"), 1, dep_time=base + 95)          # 13:30 absolute prediction
    stop(update("tie"), 1, dep_delay=-60)                   # early
    t = update("back-720"); stop(t, 3); stop(t, 1, arr_delay=180); stop(t, 2)   # out of order + propagation
    update("day-855", relationship=3)                       # whole trip cancelled
    stop(update("back-765"), stop_id="S1", rel=1)           # skipped, matched on stop id
    stop(update("extra"), 1, rel=2)                         # no data
    update("typeless")                                      # trip known, no prediction
    stop(update("day-990", date="2026-12-22"), 1, dep_delay=0)
    stop(update("back-900", date="2026-12-22", relationship=3), 2, dep_delay=30)
    f.entity.add().id = "not-a-trip-update"
    return f.SerializeToString()


# ---------------------------------------------------------------- requests
CLOCKS = {
    "noon": "2026-12-22T12:00:00", "after_midnight": "2026-12-23T00:10:00",
    "spring_eve": "2027-03-27T23:00:00", "spring": "2027-03-28T01:30:00", "autumn_eve": "2027-10-30T23:00:00",
}
D, C = "/api/departures?", "/api/concise/departures?"
EPOCH = int(datetime(2026, 12, 22, 9, 0, tzinfo=api.AMSTERDAM_TZ).timestamp())
REQUESTS = [
    "/", "/api/cities", "/api/realtime/status", "/nope", "/api/cities/",
    "/api/stops", "/api/stops?limit=2", "/api/stops?q=CENTR", "/api/stops?q=1003", "/api/stops?q=%25",
    "/api/stops?q=S5&city=K%C3%B6ln", "/api/stops?city=Nergens", "/api/stops?q=zzz", "/api/stops?q=+eind+",
    "/api/stops?limit=0", "/api/stops?limit=101", "/api/stops?limit=abc", "/api/stops?limit=", "/api/stops?limit=1.5",
    "/api/stops?limit=2.0", "/api/stops?limit=+3", "/api/stops?limit=1&limit=2", "/api/stops?q=" + "x" * 101,
    "/api/stops?q=" + "x" * 101 + "&limit=-4",
    "/api/options/lines?stop_id=S1", "/api/options/lines?stop_id=S7", "/api/options/lines?stop_id=nope",
    "/api/options/lines", "/api/options/lines?stop_id=",
    "/api/options/destinations?stop_id=S1", "/api/options/destinations?stop_id=S3", "/api/options/destinations",
    "/api/options/routes?stop_id=S1&destination=Zuid", "/api/options/routes?stop_id=S1&destination=+Noord+",
    "/api/options/routes?stop_id=S1&destination=Special%2C+event", "/api/options/routes",
    "/api/options/routes?stop_id=&destination=",
    "/api/route/R1/destinations?stop_id=S1", "/api/route/none/destinations?stop_id=S1", "/api/route/R1/destinations",
    D + "stop_id=S1", D + "stop_id=S1&limit=100", D + "stop_id=S1&limit=1", D + "stop_id=S7", D + "stop_id=nope",
    D + "stop_id=S1&direction_id=0", D + "stop_id=S1&direction_id=1", D + "stop_id=S1&direction_id=",
    D + "stop_id=S1&route_id=R3", D + "stop_id=S1&route_id=", D + "stop_id=S1&destination=Zuid",
    D + "stop_id=S1&destination=Zuid%2C+100%25+Plein",
    D + "stop_id=S1&towards_stop_id=S4", D + "stop_id=S1&towards_station=Noord%2C+Eindpunt",
    D + "stop_id=S1&direction_id=1&towards_stop_id=S3", D + "stop_id=S1&towards_stop_id=S4&towards_station=x",
    D + f"stop_id=S1&before_epoch={EPOCH}", D + f"stop_id=S1&before_epoch={EPOCH}&limit=3",
    D + "stop_id=S1&before_epoch=9999999999&limit=4", D + "stop_id=S1&before_epoch=0",
    D + "", D + "stop_id=", D + "stop_id=S1&limit=101", D + "stop_id=S1&before_epoch=x", D + "limit=0&before_epoch=x",
    C + "stop_id=S1&direction_id=0", C + "stop_id=S1&direction_id=1", C + "stop_id=S1&direction_id=7",
    C + "stop_id=nope&direction_id=0", C + "stop_id=S1", C + "stop_id=S1&direction_id=x", C + "", C + "stop_id=S1&direction_id=01",
]


async def call(target: str):
    path, _, query = target.partition("?")
    from urllib.parse import unquote
    sent = []

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message):
        sent.append(message)

    await api.app({"type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "GET",
                   "scheme": "http", "path": unquote(path), "raw_path": path.encode(), "root_path": "",
                   "query_string": query.encode(), "headers": [(b"host", b"testserver")],
                   "client": ("127.0.0.1", 1), "server": ("testserver", 80)}, receive, send)
    body = b"".join(m.get("body", b"") for m in sent)
    return {"status": sent[0]["status"], "body": json.loads(body) if body else None}


def freeze(local: str) -> float:
    fixed = datetime.fromisoformat(local).replace(tzinfo=api.AMSTERDAM_TZ)

    class Frozen(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls.fromtimestamp(fixed.timestamp(), tz)

    api.datetime = Frozen
    epoch = fixed.timestamp()
    realtime.time = types.SimpleNamespace(time=lambda: epoch)
    return epoch


def main():
    FIXTURES.mkdir(exist_ok=True)
    archive = FIXTURES / "gtfs.zip"
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as z:
        for name, text in gtfs_files().items():
            z.writestr(zipfile.ZipInfo(name, (2026, 12, 22, 0, 0, 0)), text.encode())
        z.comment = b"synthetic test feed"
    (FIXTURES / "feed.pb").write_bytes(feed("20261222"))
    (FIXTURES / "stop_city_overrides.csv").write_text("stop_id,city\nS5,Köln\nS1, Centrum \nS2,\n", encoding="utf-8")

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        tmp = Path(tmp)
        for name in ("gtfs.zip", "stop_city_overrides.csv"):
            (tmp / name).write_bytes((FIXTURES / name).read_bytes())
        builder.ZIP_FILE, builder.DB_FILE = tmp / "gtfs.zip", tmp / "gtfs_nl.db"
        builder.CITY_OVERRIDES_FILE = tmp / "stop_city_overrides.csv"
        builder.download_gtfs = lambda force=False: None
        real_fsync, os.fsync = os.fsync, lambda fd: None  # original fails here on Windows
        builder.build_database(force=True)
        os.fsync = real_fsync

        api.DB_FILE = builder.DB_FILE
        conn = api.db_conn()
        tables = {t: [list(r) for r in conn.execute(f"SELECT * FROM {t} ORDER BY 1, 2, 3" if t not in (
            "trip_ends", "stop_city_overrides") else f"SELECT * FROM {t} ORDER BY 1")]
            for t in ("routes", "trips", "stops", "stop_times", "calendar", "calendar_dates", "trip_ends",
                      "stop_city_overrides")}
        schema = sorted(" ".join(r[0].split()) for r in conn.execute(
            "SELECT sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%'"))
        conn.close()

        cache = realtime.trip_updates
        payload = (FIXTURES / "feed.pb").read_bytes()
        responses = {}
        for name, local in CLOCKS.items():
            epoch = freeze(local)
            cache._updates, cache._entity_count = cache._parse(payload)
            cache._last_success = cache._last_changed = epoch - 42
            cache._last_status_code, cache._refresh_count, cache._download_bytes = 200, 1, len(payload)
            wanted = REQUESTS if name == "noon" else [r for r in REQUESTS if r.startswith((D + "stop_id=S1", C + "stop_id=S1"))]
            responses[name] = {"now": int(epoch), "requests": {r: asyncio.run(call(r)) for r in wanted}}

    def dump(name, value, indent=1):
        with io.open(FIXTURES / name, "w", encoding="utf-8", newline="\n") as out:
            json.dump(value, out, ensure_ascii=False, indent=indent)

    dump("python_db.json", {"tables": tables, "schema": schema})
    dump("python_responses.json", responses, None)
    dump("python_openapi.json", api.app.openapi())
    print("recorded", {k: len(v["requests"]) for k, v in responses.items()}, {k: len(v) for k, v in tables.items()})
    sys.stdout.flush()
    os._exit(0)


if __name__ == "__main__":
    main()
