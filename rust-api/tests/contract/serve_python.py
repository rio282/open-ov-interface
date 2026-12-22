"""Serve the unmodified Python API for side-by-side comparison with Rust.

Opens the database read-only and reads live updates from the given URL, so the
original project is not changed and OVapi is not polled twice.

    ../api/.venv/Scripts/python.exe -B tests/contract/serve_python.py PORT FEED_URL
"""
import sqlite3
import sys
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "api" / "src"))

connect = sqlite3.connect
sqlite3.connect = lambda path, **kw: connect(f"{Path(path).as_uri()}?mode=ro", uri=True, **kw)

import uvicorn  # noqa: E402
from open_ov_interface import api, realtime  # noqa: E402

realtime.FEED_URL = sys.argv[2]
uvicorn.run(api.app, host="127.0.0.1", port=int(sys.argv[1]), log_level="warning")
