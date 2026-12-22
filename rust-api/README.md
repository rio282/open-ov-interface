# Open OV Interface: Rust API

Departure times for Dutch public transport, with live predictions from OVapi.
A rewrite of the Python API in `../api` with the same endpoints and database.

## Run

Build the database once. This downloads about 250 MB and writes about 1.6 GB to `src/resources`:

```console
cargo run --release -- --build
```

**Rebuild every day or two.** OVapi renumbers trips when it publishes a new timetable, and live updates
only match the current one. With an old timetable, departures fall back to "Scheduled · no live update".

The server starts when the build is done. Afterwards, start it without `--build`:

```console
cargo run --release
```

| Option | Meaning |
|---|---|
| `--web` | Serve the web page at `/` |
| `--build` | Fetch a newer timetable if there is one, rebuild the database, then start |
| `--force-download` | With `--build`: download the timetable even if the local copy is current |
| `--host`, `--port` | Address and port; default `0.0.0.0` and `8001` |

Settings are listed in [.env.example](.env.example). On a Raspberry Pi set `BUILD_MODE=safe`.

To use the database made by the Python version, set `OVAPI_DATA_DIR=../api/src/open_ov_interface/resources`.
It is opened read-only; do not combine this with `--build`.

## Deploy

`target/release/rust-api` is a single file that includes the web page. Run it from a folder that holds
`.env`, or set the variables in the service manager. It stops cleanly on Ctrl+C and SIGTERM.
Stop the server before rebuilding on Windows, where a file in use cannot be replaced.

**Keep it on your own network.** There is no authentication; see [docs/SECURITY.md](docs/SECURITY.md).

## More

[Architecture](docs/ARCHITECTURE.md) · [API](docs/API_REFERENCE.md) · [Decisions](docs/DECISIONS.md) ·
[Development](docs/DEVELOPMENT.md) · [Benchmarks](docs/BENCHMARKS.md) · [Migration plan](docs/MIGRATION_PLAN.md)
