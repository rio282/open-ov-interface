# Benchmarks

Measured on 2026-12-22 on a Windows 11 laptop (AMD Ryzen 7 5825U). **Not yet measured on a Raspberry Pi.**

Both servers ran at the same time on the same 1.6 GB database with the same live feed, and were measured one
after the other with `benches/compare_http.py`: one warm-up request, then 10 to 30 sequential requests per case.
The busiest stop has 14,668 timetable rows, the typical stop 175.

| Median response time | Python | Rust |
|---|---|---|
| Concise board, busiest stop | 448 ms | 34 ms |
| Concise board, typical stop | 58 ms | 3 ms |
| Departures, busiest stop | 624 ms | 38 ms |
| Departures, typical stop | 58 ms | 4 ms |
| Lines at a stop, busiest | 471 ms | 33 ms |
| Lines at a stop, typical | 417 ms | 2 ms |
| Destinations, busiest | 1,422 ms | 41 ms |
| Destinations, typical | 1,341 ms | 2 ms |
| Stop search, `centraal`, 50 results | 139 ms | 122 ms |
| Cities | 5 ms | 5 ms |
| Concise board, typical stop, 8 clients | 6 requests/s | 898 requests/s |

A later Rust-only run on a busier machine was up to about twice as slow per case (695 requests/s).
**Stop search is not meaningfully faster.** Its time goes into finding the main direction of every match;
storing that during the build would fix it, but changes the database schema.

| Memory | Python | Rust |
|---|---|---|
| Server, after the benchmark | 173 MB (peak 261 MB) | 23 MB (peak 29 MB) |

| Full Rust build (18.5 million stop times) | Time | Peak memory |
|---|---|---|
| `BUILD_MODE=fast` | 97 s, with other work running | 1,102 MB |
| `BUILD_MODE=safe` | 80 s, with other work running | 50 MB |

The Python build was not timed. On this machine safe mode is the better choice; the default is still `fast`, as in Python.

## Refresh cost, 23 December 2026

A build in safe mode on the same PC, before and after tuning it for a Raspberry Pi. One run each.

| | Before | After |
|---|---|---|
| Duration | 99 s | 58 s |
| Processor time | 89 s | 54 s |
| Written | 2.38 GB | 2.30 GB |
| Read | 8.5 GB | 6.8 GB |
| Peak memory | 58 MB | 49 MB |

More SQLite cache saves little: 64 MB instead of 16 MB wrote 18% less but peaked at 150 MB.
