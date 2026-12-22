"""Measure latency and throughput of a running API. Usage: compare_http.py NAME=URL..."""
import http.client
import statistics
import sys
import threading
import time
from urllib.parse import urlsplit

BUSY, TYPICAL = "3925080", "4261237"  # 14,668 and 175 timetable rows
CASES = [
    ("concise, busiest stop", f"/api/concise/departures?stop_id={BUSY}&direction_id=0", 30),
    ("concise, typical stop", f"/api/concise/departures?stop_id={TYPICAL}&direction_id=1", 30),
    ("departures, busiest stop", f"/api/departures?stop_id={BUSY}", 30),
    ("departures, typical stop", f"/api/departures?stop_id={TYPICAL}", 30),
    ("options/lines, busiest stop", f"/api/options/lines?stop_id={BUSY}", 10),
    ("options/lines, typical stop", f"/api/options/lines?stop_id={TYPICAL}", 10),
    ("options/destinations, busiest", f"/api/options/destinations?stop_id={BUSY}", 10),
    ("options/destinations, typical", f"/api/options/destinations?stop_id={TYPICAL}", 10),
    ("stops?q=centraal&limit=50", "/api/stops?q=centraal&limit=50", 20),
    ("cities", "/api/cities", 20),
]


def fetch(connection, path):
    start = time.perf_counter()
    connection.request("GET", path)
    response = connection.getresponse()
    response.read()
    assert response.status == 200, (path, response.status)
    return (time.perf_counter() - start) * 1000


def throughput(address, path, clients=8, seconds=4):
    counts = [0] * clients
    end = time.perf_counter() + seconds

    def work(i):
        connection = http.client.HTTPConnection(address, timeout=60)
        while time.perf_counter() < end:
            fetch(connection, path)
            counts[i] += 1

    start = time.perf_counter()
    threads = [threading.Thread(target=work, args=(i,)) for i in range(clients)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    return sum(counts) / (time.perf_counter() - start)


for argument in sys.argv[1:]:
    name, url = argument.split("=", 1)
    address = urlsplit(url).netloc
    connection = http.client.HTTPConnection(address, timeout=60)
    for label, path, count in CASES:
        fetch(connection, path)  # warm up
        times = sorted(fetch(connection, path) for _ in range(count))
        print(f"{name:8} {label:32} median {statistics.median(times):8.1f} ms   p95 {times[int(count * .95) - 1]:8.1f} ms", flush=True)
    rate = throughput(address, CASES[1][1])
    print(f"{name:8} {'concise typical, 8 clients':32} {rate:8.1f} requests/s", flush=True)
