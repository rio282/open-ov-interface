# Decisions

Approved by the project owner on 2026-12-22 (D1–D5) or made during implementation (D6 onwards).

| # | Decision | Reason |
|---|---|---|
| D1 | Fix two Python bugs: departures after midnight were missing, and live data leaked onto other service days. | Copying them would mean copying wrong answers. The JSON format is unchanged. |
| D2 | Keep the four option/route endpoints although nothing in this repository calls them. | Something outside the repository might. |
| D3 | Leave empty `city` values empty. | Deriving a town from the stop name would sometimes be wrong. Revisit after parity. |
| D4 | Keep `0.0.0.0` and no authentication, and add limits on request work. | Home-network use is assumed. Do not expose the service to the internet as is. |
| D5 | Same SQLite schema; databases built by Python work unchanged and are opened read-only. | Allows comparison on identical data. |
| D6 | `rusqlite`, not SQLx. | SQLx also runs SQLite on a background thread, and its compile-time checks need a database or a prepared cache at build time. Some queries here are assembled dynamically. |
| D7 | One connection per request instead of the pool proposed in the discovery report. | Opening is cheap (a whole request for a typical stop takes about 3 ms), a rebuilt database is picked up without a restart, and no idle handle blocks the builder's file replacement on Windows. |
| D8 | Hand-written `prost` structs for the few GTFS-Realtime fields used. | Avoids needing `protoc`. Tested against a feed encoded by Google's Python bindings. |
| D9 | Undated live updates apply only to departures within 12 hours of now. | Without a date, Python applied them to every service day, which is the same leak as in D1. |
| D10 | On HTTP 429/503 honour `Retry-After`; otherwise back off exponentially up to 15 minutes. | OVapi returned 429 during discovery after a few closely spaced requests. |
| D11 | `last_error` in the status endpoint is a short category, not raw exception text. Details go to the log. | Avoids leaking internals. |
| D12 | Web assets are embedded in the binary. | Single-file deployment. |
| D14 | `--build` downloads the timetable when OVapi has a newer one; Python reused any existing file. | Trip numbers change between timetables. With a nine-day-old one, 39% of live trips no longer matched, including nearly all of GVB. |
| D15 | Carry the last known delay on to stops the feed does not list. | Required by GTFS-Realtime. In one feed, 18,955 of 24,871 stops due within the hour on live trips were not listed. |
| D16 | The server refreshes the timetable itself, every night at 04:00 Dutch time by default. | Requested by the user. Without it, live updates stop matching as the timetable ages. A scheduler outside the program could not swap the file on Windows while the server runs. |
| D17 | The refresh only replaces databases that carry this program's build marker. | `OVAPI_DATA_DIR` may point to the Python project, which must stay unchanged. |
| D18 | Listen for `wake` and `hibernate` with core NATS, only if `OVAPI_NATS_URL` is set. | Requested by the user. Core NATS is enough for commands that matter now; JetStream would replay old ones. |
| D19 | While hibernating, timetable requests get `503`; they do not wake the server. | Only `wake` should wake it. A schedule without live data would look like a normal answer. |
| D20 | If both messages are waiting, `wake` wins. Waking does not shorten the polling interval. | They arrive on separate subscriptions, so their order can be lost. OVapi blocks frequent requests. |
| D21 | On a shared computer, systemd sets priority and limits, not the program. | Works for the whole service without platform-specific code, and can be changed without rebuilding. |
| D22 | A finished build is checked with `quick_check` instead of `integrity_check`. | It skips comparing 18 million index entries with their table, right after creating those indexes: 1.7 GB less to read. Damaged pages are still found. |
| D23 | Safe mode commits every 500,000 rows instead of Python's 20,000. | Every commit flushes the disk, and an interrupted file starts over anyway. |
| D13 | The OpenAPI document is a static file taken from the Python app. | Small, stable API; a test checks that every documented path is served. |
