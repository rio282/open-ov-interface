"""Compare a running Python API with a running Rust API on the same database.

    ../api/.venv/Scripts/python.exe -B tests/contract/compare_live.py PYTHON_URL RUST_URL DATABASE FEED_FILE

Accepts only the approved differences: trips of the previous service day after
midnight, and live data that Python shows on the wrong day.
"""
import json
import random
import sqlite3
import sys
from datetime import datetime
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import urlopen
from zoneinfo import ZoneInfo

from google.transit import gtfs_realtime_pb2 as pb

PYTHON, RUST, DATABASE, FEED = sys.argv[1:5]
LIVE = ("realtime", "realtime_status", "expected_departure_epoch", "expected_departure_time_display", "delay_seconds")

feed = pb.FeedMessage()
feed.ParseFromString(Path(FEED).read_bytes())
in_feed = {(e.trip_update.trip.trip_id, e.trip_update.trip.start_date) for e in feed.entity if e.HasField("trip_update")}
print("feed entries without a date:", sum(1 for _, date in in_feed if not date))


def get(base, target):
    try:
        with urlopen(base + target, timeout=60) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        return error.code, json.load(error)


stats = {"requests": 0, "rows": 0, "night": 0, "leaked": 0, "reordered": 0}


def problems(target):
    (p_status, p), (r_status, r) = get(PYTHON, target), get(RUST, target)
    if p_status != r_status:
        return f"status {p_status} != {r_status}"
    if "/departures" not in target:
        if p != r and sorted(map(str, next(iter(v for v in p.values() if isinstance(v, list))))) == sorted(
                map(str, next(iter(v for v in r.values() if isinstance(v, list))))):
            stats["reordered"] += 1  # equal sort keys, so the order is unspecified
            return None
        return None if p == r else "bodies differ"
    if p["stop"] != r["stop"]:
        return "stop differs"
    today = datetime.now(ZoneInfo("Europe/Amsterdam")).date().isoformat()
    ours = [d for d in r["departures"] if d["service_date"] >= today]
    night = len(r["departures"]) - len(ours)
    stats["night"] += night
    key = lambda d: (d["departure_epoch"], d["service_date"], d["trip_id"], d["stop_sequence"])
    theirs = p["departures"][night:] if "before_epoch" in target else p["departures"][:len(ours)]
    if not night and len(ours) != len(p["departures"]):
        return "different number of departures"
    # A page can end between simultaneous departures; compare those by time only.
    edge = {theirs[0]["departure_epoch"], theirs[-1]["departure_epoch"]} if theirs else set()
    a, b = sorted(theirs, key=key), sorted(ours, key=key)
    if [d["departure_epoch"] for d in a] != [d["departure_epoch"] for d in b]:
        return "departure times differ"
    b = {key(d): d for d in b}
    for old in a:
        new = b.get(key(old))
        if new is None:
            if old["departure_epoch"] in edge:
                continue
            return f"missing {key(old)}"
        stats["rows"] += 1
        fields = {f for f in old if old[f] != new.get(f)} | (new.keys() - old.keys())
        if fields:
            date = old["service_date"].replace("-", "")
            if fields <= set(LIVE) and (old["trip_id"], date) not in in_feed and new["realtime_status"] == "scheduled_only":
                stats["leaked"] += 1
                continue
            return f"{key(old)} differs in {sorted(fields)}: {[(old[f], new.get(f)) for f in fields]}"
    return None


db = sqlite3.connect(f"{Path(DATABASE).resolve().as_uri()}?mode=ro", uri=True)
stops = [row[0] for row in db.execute("SELECT stop_id FROM stops WHERE location_type='0' ORDER BY stop_id")]
random.seed(20261222)
targets = [f"/api/stops?{urlencode({'q': q, 'limit': 50})}" for q in ("centraal", "Utrecht", "'s-", "100", "ü", "zz", "")]
targets.append("/api/cities")
for stop in random.sample(stops, int(sys.argv[5]) if len(sys.argv) > 5 else 40):
    s = quote(stop)
    targets += [f"/api/departures?stop_id={s}&limit=40", f"/api/departures?stop_id={s}&direction_id=0",
                f"/api/departures?stop_id={s}&before_epoch=9999999999", f"/api/options/lines?stop_id={s}"]
for stop in random.sample(stops, 6):  # slow in Python
    targets.append(f"/api/options/destinations?stop_id={quote(stop)}")

failed = 0
for target in targets:
    stats["requests"] += 1
    # The clock can tick between the two requests, so try twice.
    if (problem := problems(target)) and (problem := problems(target)):
        failed += 1
        print("DIFF", target, problem[:600])
print(stats, "differences:", failed)
sys.exit(bool(failed))
