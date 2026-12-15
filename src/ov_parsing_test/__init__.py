"""OVapi application entry point.

Run from the directory containing this package:
    python -m <package_name> [--build] [--web] [--host HOST] [--port PORT]
"""
import argparse
import logging

try:  # Package execution: python -m package_name
    from . import api
    from .builder import DB_FILE, build_database
except ImportError:  # Direct execution: python __init__.py
    import api
    from builder import DB_FILE, build_database


def main() -> None:
    parser = argparse.ArgumentParser(description="OVapi GTFS API and optional web UI")
    parser.add_argument("--build", action="store_true", help="Download GTFS if needed and rebuild the database")
    parser.add_argument("--web", action="store_true", help="Enable the browser UI at /")
    parser.add_argument("--host", default="0.0.0.0", help="Bind address (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8001, help="Port (default: 8001)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.build:
        build_database(force=True)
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
