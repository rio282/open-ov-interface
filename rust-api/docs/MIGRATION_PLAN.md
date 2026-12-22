# Migration plan

Status on 2026-12-22: all endpoints and the builder are implemented and tested. Nothing is deployed.

| Milestone | Status |
|---|---|
| 1. Dependencies, tooling, recorded Python behaviour | done |
| 2. Configuration, errors, time and departure rules | done |
| 3. Database queries | done |
| 4. Live feed: parser, cache, polling with backoff | done |
| 5. HTTP endpoints, web page, API documentation | done |
| 6. Database builder with resume | done |
| 7. Contract tests, benchmarks, documentation | done |
| 8. Nightly timetable refresh | done |
| 9. Wake and hibernate over NATS | done; tested with a simulated NATS server |
| 10. Trial on the Raspberry Pi with the ESP32 display | **next** |

## Verified

- 45 automated tests, Clippy without warnings, `cargo audit` without findings.
- 177 recorded Python responses, compared except for the differences listed in API_REFERENCE.md.
- 248 requests on the real database gave no unexplained differences (two runs of `compare_live.py`).
- A full Rust build is row for row identical to the existing Python-built database.
- The web page: search, departures and earlier departures, in a browser.

## Not verified

- Raspberry Pi: compiling, speed, and `SIGTERM` shutdown under systemd.
- A real NATS server.
- The ESP32 itself. Tests only check the response fields and that the body has a known length.
- Running for days, including a midnight and a timetable change.

## Open decisions

The behaviour kept from Python in API_REFERENCE.md: paging ties, search wildcards, clock-change nights and
empty cities. Also the default build mode and faster stop search (see BENCHMARKS.md).
