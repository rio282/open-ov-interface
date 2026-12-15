"""OVapi application entry point.

Usage:
    python -m ovapi                 # API only
    python -m ovapi --web           # API + browser UI
    python -m ovapi --build         # rebuild database, then API only
    python -m ovapi --build --web   # rebuild database, then API + browser UI
"""
import argparse
import logging
from dotenv import load_dotenv

try:  # Package execution: python -m ovapi
    from . import api
    from .builder import DB_FILE, build_database
except ImportError:  # Direct execution from the package directory
    import api
    from builder import DB_FILE, build_database

load_dotenv()

def main() -> None:
    parser = argparse.ArgumentParser(description="OVapi GTFS API and optional web UI")
    parser.add_argument("--build", action="store_true", help="Download GTFS if needed and rebuild the database")
    parser.add_argument("--web", action="store_true", help="Enable the browser UI at /")
    parser.add_argument("--force-download", action="store_true",
                        help="Download a fresh GTFS ZIP instead of reusing resources/gtfs-nl.zip")
    parser.add_argument("--host", default="0.0.0.0", help="Bind address (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8001, help="Port (default: 8001)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
                        datefmt="%Y-%m-%d %H:%M:%S")

    if args.build:
        build_database(force=True, force_download=args.force_download)
    elif not DB_FILE.exists():
        parser.error(f"Database not found: {DB_FILE}. Run with --build first.")

    api.WEB_ENABLED = args.web
    logging.getLogger("ovapi").info(
        "Starting API on %s:%s (web UI %s)",
        args.host, args.port, "enabled" if args.web else "disabled",
    )
    import uvicorn
    uvicorn.run(api.app, host=args.host, port=args.port, reload=False)


if __name__ == "__main__":
    main()
