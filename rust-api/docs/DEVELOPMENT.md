# Development

Needs a current stable Rust toolchain, a C compiler (SQLite is compiled in), `cargo-nextest` and `cargo-audit`.

```console
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo nextest run
cargo audit
```

## Tests

- Unit tests sit next to the code.
- `tests/contract.rs` builds a small database and compares responses and tables with recordings of the Python API.
- `tests/network.rs` tests polling and downloading against a local server.

No test uses the internet. The recordings in `tests/fixtures` come from the unmodified Python code:

```console
../api/.venv/Scripts/python.exe -B tests/contract/record_python.py
```

## Comparing both APIs on real data

Serve one downloaded copy of the live feed locally, so both see the same data and OVapi is not polled twice.
Then start `tests/contract/serve_python.py` and the Rust API with `OVAPI_TRIP_UPDATES_URL` set to that copy, and
`OVAPI_TIMETABLE_REFRESH=off`, and run `tests/contract/compare_live.py`. Each script explains its arguments. `benches/compare_http.py` measures speed.
