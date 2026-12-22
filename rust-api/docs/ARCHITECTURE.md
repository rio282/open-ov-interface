# Architecture

One binary with two jobs: build the timetable database (`--build`) and serve departures from it.

| Module | Responsibility |
|---|---|
| `main.rs` | Command line, start-up order, shutdown |
| `config.rs` | Reads and validates environment settings |
| `domain/` | GTFS times and which departures belong on a board. No I/O |
| `store/` | Read-only SQLite queries, request limits, cached service calendar |
| `realtime/` | Polls the live feed, decodes it, answers lookups |
| `http/` | Routes, input validation, response shapes, error format, embedded pages |
| `refresh.rs` | Decides when to look for a new timetable, and swaps it in while serving |
| `power.rs` | Active or hibernating; everything that must react waits on it |
| `nats.rs` | Sets that mode on `wake` and `hibernate` messages |
| `builder/` | Downloads the GTFS archive and imports it |

## A departure request

1. `http` validates the query string and reports all problems at once, in FastAPI's format.
2. `store` waits for one of a few permits and opens a connection on a blocking thread.
3. It selects every trip that calls at the stop and runs in the nine-day window. The window starts
   yesterday, because GTFS stores 00:20 as 24:20 on the previous service day.
4. `domain` turns those into instants, sorts them and picks the page.
5. Full details are read only for the rows on the page, and live predictions are added.

## Live data

One task polls OVapi. Each download is decoded into an immutable snapshot that replaces the previous one,
so a request holds a lock only long enough to copy a pointer. After a failure the last good snapshot stays
in use; its age is visible in `/api/realtime/status`.

## Database build

The import writes to `gtfs_nl.building.db` and records each finished phase, so an interrupted build
resumes. After an integrity check the file replaces the live database in one rename. A running server
notices the new file on its next request.

## Nightly refresh

`refresh.rs` runs the same build inside the server, in three steps: `update_archive` asks OVapi for a newer
archive, `prepare` does the slow work next to the live database, and `publish` renames the result. Before the
rename it takes all query permits, because Windows cannot replace an open file; requests wait for that moment
instead of failing. The build has its own thread, so stopping the server does not wait for it, and the next
start resumes it.

## Errors

Every error leaves as `{"detail": ...}`. `StoreError` and the poller's `RefreshError` are typed because code
reacts to them; the builder and start-up use `anyhow`, because there the only reaction is to report and stop.
Internal details go to the log, never to the client. Each request has an ID, returned as `x-request-id`.
