"""Fast, observable OVapi GTFS -> SQLite builder.

The import is deliberately single-writer: SQLite permits concurrent readers but
serializes writes. Progress is reported every few seconds, including current
memory, rows written, database size, throughput and estimated completion.
"""
from __future__ import annotations

import csv
import io
import logging
import os
import shutil
import sqlite3
import threading
import time
import zipfile
from pathlib import Path
from typing import Optional

import requests

BASE_DIR = Path(__file__).resolve().parent
RESOURCES_DIR = BASE_DIR / "resources"
RESOURCES_DIR.mkdir(parents=True, exist_ok=True)
GTFS_URL = "https://gtfs.ovapi.nl/nl/gtfs-nl.zip"
ZIP_FILE = RESOURCES_DIR / "gtfs-nl.zip"
DB_FILE = RESOURCES_DIR / "gtfs_nl.db"
CITY_OVERRIDES_FILE = RESOURCES_DIR / "stop_city_overrides.csv"
USER_AGENT = "OVapi-GTFS-Explorer/1.0 (local personal project)"
BATCH_SIZE = int(os.getenv("OVAPI_BATCH_SIZE", "50000"))
PROGRESS_INTERVAL = float(os.getenv("OVAPI_PROGRESS_INTERVAL", "2.0"))
log = logging.getLogger("ovapi.builder")

# Secondary indexes are intentionally deferred until all bulk inserts finish.
SCHEMA = """
         CREATE TABLE routes
         (
             route_id         TEXT PRIMARY KEY,
             agency_id        TEXT,
             agency_name      TEXT,
             route_short_name TEXT,
             route_long_name  TEXT,
             route_desc       TEXT,
             route_type       TEXT,
             route_color      TEXT,
             route_text_color TEXT
         );
         CREATE TABLE trips
         (
             trip_id         TEXT PRIMARY KEY,
             route_id        TEXT NOT NULL,
             service_id      TEXT,
             direction_id    TEXT,
             trip_headsign   TEXT,
             trip_short_name TEXT,
             shape_id        TEXT
         );
         CREATE TABLE stops
         (
             stop_id        TEXT PRIMARY KEY,
             stop_code      TEXT,
             stop_name      TEXT,
             stop_desc      TEXT,
             stop_lat       REAL,
             stop_lon       REAL,
             zone_id        TEXT,
             location_type  TEXT,
             parent_station TEXT,
             platform_code  TEXT,
             city           TEXT
         );
         CREATE TABLE stop_times
         (
             trip_id        TEXT    NOT NULL,
             stop_id        TEXT    NOT NULL,
             stop_sequence  INTEGER NOT NULL,
             arrival_time   TEXT,
             departure_time TEXT,
             pickup_type    TEXT,
             drop_off_type  TEXT,
             PRIMARY KEY (trip_id, stop_sequence)
         ) WITHOUT ROWID;
         CREATE TABLE calendar
         (
             service_id TEXT PRIMARY KEY,
             monday     TEXT,
             tuesday    TEXT,
             wednesday  TEXT,
             thursday   TEXT,
             friday     TEXT,
             saturday   TEXT,
             sunday     TEXT,
             start_date TEXT,
             end_date   TEXT
         );
         CREATE TABLE calendar_dates
         (
             service_id     TEXT,
             date           TEXT,
             exception_type TEXT
         );
         CREATE TABLE stop_city_overrides
         (
             stop_id TEXT PRIMARY KEY,
             city    TEXT NOT NULL
         ); \
         """

INDEXES = """
          CREATE INDEX idx_routes_number ON routes (route_short_name);
          CREATE INDEX idx_routes_type ON routes (route_type);
          CREATE INDEX idx_trips_route ON trips (route_id);
          CREATE INDEX idx_trips_headsign ON trips (trip_headsign);
          CREATE INDEX idx_stop_times_stop_trip ON stop_times (stop_id, trip_id);
          CREATE INDEX idx_stops_name ON stops (stop_name);
          CREATE INDEX idx_stops_city ON stops (city);
          CREATE INDEX idx_calendar_dates_date ON calendar_dates (date);
          CREATE UNIQUE INDEX idx_trip_ends_trip ON trip_ends (trip_id); \
          """


class BuildProgress:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.started = time.monotonic()
        self.phase = "Starting"
        self.percent = 0.0
        self.rows = 0
        self.db_path: Optional[Path] = None
        self.done = False

    def update(self, *, phase=None, percent=None, rows=0, db_path=None):
        with self.lock:
            if phase is not None:
                self.phase = phase
            if percent is not None:
                self.percent = max(self.percent, min(99.9, float(percent)))
            self.rows += rows
            if db_path is not None:
                self.db_path = db_path

    def snapshot(self):
        with self.lock:
            return self.phase, self.percent, self.rows, self.db_path


def _memory_mb() -> Optional[float]:
    """Current RSS in MB; uses psutil when installed, Linux /proc otherwise."""
    try:
        import psutil  # optional, not required
        return psutil.Process(os.getpid()).memory_info().rss / (1024 * 1024)
    except ImportError:
        try:
            with open("/proc/self/status", encoding="ascii") as f:
                for line in f:
                    if line.startswith("VmRSS:"):
                        return int(line.split()[1]) / 1024
        except (OSError, ValueError, IndexError):
            pass
    return None


def _file_mb(path: Optional[Path]) -> float:
    try:
        return path.stat().st_size / (1024 * 1024) if path and path.exists() else 0.0
    except OSError:
        return 0.0


def _progress_monitor(state: BuildProgress, stop: threading.Event) -> None:
    while not stop.wait(PROGRESS_INTERVAL):
        phase, percent, rows, db_path = state.snapshot()
        elapsed = max(0.001, time.monotonic() - state.started)
        rate = rows / elapsed
        mem = _memory_mb()
        mem_text = f"{mem:.0f} MB" if mem is not None else "unavailable"
        log.info(
            "BUILD %5.1f%% | %-24s | rows written: %s | %.0f rows/s | RAM: %s | DB: %.0f MB | elapsed: %s",
            percent, phase, f"{rows:,}", rate, mem_text,
            _file_mb(db_path), _duration(elapsed),
        )


def _duration(seconds: float) -> str:
    seconds = max(0, int(seconds))
    return f"{seconds // 3600:02d}:{(seconds % 3600) // 60:02d}:{seconds % 60:02d}"


def download_gtfs(force: bool = False) -> None:
    if ZIP_FILE.exists() and ZIP_FILE.stat().st_size > 1_000_000 and not force:
        log.info("Using existing GTFS ZIP: %s (%.1f MB)", ZIP_FILE, _file_mb(ZIP_FILE))
        return
    log.info("Downloading GTFS archive from %s", GTFS_URL)
    headers = {"User-Agent": USER_AGENT, "Accept-Encoding": "identity"}
    temp_file = ZIP_FILE.with_suffix(".zip.part")
    try:
        with requests.get(GTFS_URL, headers=headers, timeout=(30, 600), stream=True) as response:
            response.raise_for_status()
            total = int(response.headers.get("Content-Length", "0") or 0)
            downloaded = 0
            last_report = time.monotonic()
            with open(temp_file, "wb", buffering=1024 * 1024) as out:
                for chunk in response.iter_content(1024 * 1024):
                    if not chunk:
                        continue
                    out.write(chunk)
                    downloaded += len(chunk)
                    if time.monotonic() - last_report >= PROGRESS_INTERVAL:
                        if total:
                            log.info("DOWNLOAD %5.1f%% | %.1f / %.1f MB", downloaded * 100 / total,
                                     downloaded / 1e6, total / 1e6)
                        else:
                            log.info("DOWNLOAD | %.1f MB received", downloaded / 1e6)
                        last_report = time.monotonic()
                out.flush()
                os.fsync(out.fileno())
        if not zipfile.is_zipfile(temp_file):
            raise ValueError("Downloaded file is not a valid ZIP archive")
        os.replace(temp_file, ZIP_FILE)
        log.info("Download complete: %.1f MB", _file_mb(ZIP_FILE))
    finally:
        if temp_file.exists():
            temp_file.unlink()


def archive_member(archive: zipfile.ZipFile, filename: str) -> Optional[str]:
    wanted = filename.lower()
    return next((name for name in archive.namelist()
                 if name.rsplit("/", 1)[-1].lower() == wanted), None)


def _iter_rows(archive: zipfile.ZipFile, filename: str):
    """Yield (CSV row, uncompressed bytes consumed, member size)."""
    member = archive_member(archive, filename)
    if not member:
        return
    info = archive.getinfo(member)
    with archive.open(member) as raw:
        text = io.TextIOWrapper(raw, encoding="utf-8-sig", newline="")
        reader = csv.DictReader(text)
        for row in reader:
            # ZipExtFile.tell() reports uncompressed bytes read (including buffering).
            yield row, raw.tell(), info.file_size


def safe_float(value):
    try:
        return float(value) if value not in (None, "") else None
    except (TypeError, ValueError):
        return None


def get_city_field(row):
    for key in ("municipality", "city", "locality", "town", "stop_city", "gemeente", "woonplaats"):
        value = (row.get(key) or "").strip()
        if value:
            return value
    return ""


def _insert_batches(conn, sql, rows, state, phase, base, span, member_size):
    batch = []
    count = 0
    last_update = 0.0
    for values, bytes_read in rows:
        batch.append(values)
        if len(batch) >= BATCH_SIZE:
            conn.executemany(sql, batch)
            count += len(batch)
            state.update(rows=len(batch))
            batch.clear()
        now = time.monotonic()
        if now - last_update >= 0.5:
            fraction = min(1.0, bytes_read / member_size) if member_size else 1.0
            state.update(phase=phase, percent=base + span * fraction)
            last_update = now
    if batch:
        conn.executemany(sql, batch)
        count += len(batch)
        state.update(rows=len(batch))
    state.update(phase=phase, percent=base + span)
    log.info("Imported %s: %s rows", phase, f"{count:,}")
    return count


def _member_rows(archive, filename, transform):
    for row, consumed, size in _iter_rows(archive, filename) or ():
        try:
            values = transform(row)
        except (TypeError, ValueError, KeyError):
            continue
        if values is not None:
            yield values, consumed


def load_city_overrides(conn) -> int:
    if not CITY_OVERRIDES_FILE.exists():
        return 0
    batch = []
    with open(CITY_OVERRIDES_FILE, encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames or not {"stop_id", "city"}.issubset(set(reader.fieldnames)):
            raise ValueError("stop_city_overrides.csv must have columns: stop_id,city")
        for row in reader:
            stop_id = (row.get("stop_id") or "").strip()
            city = (row.get("city") or "").strip()
            if stop_id and city:
                batch.append((stop_id, city))
                if len(batch) >= BATCH_SIZE:
                    conn.executemany("INSERT OR REPLACE INTO stop_city_overrides VALUES (?,?)", batch)
                    conn.executemany("UPDATE stops SET city=? WHERE stop_id=?", [(c, s) for s, c in batch])
                    batch.clear()
    count = conn.execute("SELECT COUNT(*) FROM stop_city_overrides").fetchone()[0]
    if batch:
        conn.executemany("INSERT OR REPLACE INTO stop_city_overrides VALUES (?,?)", batch)
        conn.executemany("UPDATE stops SET city=? WHERE stop_id=?", [(c, s) for s, c in batch])
    return count


def build_database(force: bool = False, force_download: bool = False) -> None:
    if DB_FILE.exists() and not force:
        log.info("Database already exists: %s (use --build to rebuild)", DB_FILE)
        return

    download_gtfs(force=force_download)
    if not zipfile.is_zipfile(ZIP_FILE):
        raise ValueError(f"GTFS archive is missing or invalid: {ZIP_FILE}")

    temp_db = DB_FILE.with_name(DB_FILE.stem + ".building" + DB_FILE.suffix)
    for suffix in ("", "-wal", "-shm"):
        candidate = Path(str(temp_db) + suffix)
        if candidate.exists():
            candidate.unlink()

    state = BuildProgress()
    state.db_path = temp_db
    stop_monitor = threading.Event()
    monitor = threading.Thread(target=_progress_monitor, args=(state, stop_monitor),
                               name="build-progress", daemon=True)
    monitor.start()
    conn = None
    try:
        log.info("Starting database build; batch size=%s", f"{BATCH_SIZE:,}")
        conn = sqlite3.connect(temp_db)
        # Safe for a disposable build database. The old production DB is not touched
        # until the completed temporary database is atomically promoted.
        conn.execute("PRAGMA journal_mode=OFF")
        conn.execute("PRAGMA synchronous=OFF")
        conn.execute("PRAGMA temp_store=MEMORY")
        conn.execute("PRAGMA locking_mode=EXCLUSIVE")
        conn.execute("PRAGMA cache_size=-65536")  # about 64 MiB page cache
        conn.execute("PRAGMA foreign_keys=OFF")
        conn.executescript(SCHEMA)

        # Weighted progress is based on the uncompressed CSV member sizes.
        with zipfile.ZipFile(ZIP_FILE) as archive:
            sizes = {}
            for name in ("routes.txt", "trips.txt", "stops.txt", "stop_times.txt", "calendar.txt",
                         "calendar_dates.txt"):
                member = archive_member(archive, name)
                sizes[name] = archive.getinfo(member).file_size if member else 0
            active = [(n, s) for n, s in sizes.items() if s]
            total_size = sum(s for _, s in active) or 1
            import_end = 84.0
            cursor = 0.0

            # Agencies are small; read once to resolve agency names.
            agency_names = {}
            for row, _, _ in _iter_rows(archive, "agency.txt") or ():
                agency_names[(row.get("agency_id") or "").strip()] = (row.get("agency_name") or "Unknown").strip()
            default_agency = next(iter(agency_names.values())) if len(
                agency_names) == 1 and "" in agency_names else "Unknown"

            specs = [
                ("routes.txt", "routes", 9.0, "INSERT OR REPLACE INTO routes VALUES (?,?,?,?,?,?,?,?,?)",
                 lambda r: (r.get("route_id", ""), (r.get("agency_id") or "").strip(),
                            agency_names.get((r.get("agency_id") or "").strip(), default_agency),
                            r.get("route_short_name", ""), r.get("route_long_name", ""), r.get("route_desc", ""),
                            r.get("route_type", ""), r.get("route_color", ""), r.get("route_text_color", ""))),
                ("trips.txt", "trips", 18.0, "INSERT OR REPLACE INTO trips VALUES (?,?,?,?,?,?,?)",
                 lambda r: (r.get("trip_id", ""), r.get("route_id", ""), r.get("service_id", ""),
                            r.get("direction_id", ""), r.get("trip_headsign", ""), r.get("trip_short_name", ""),
                            r.get("shape_id", ""))),
                ("stops.txt", "stops", 10.0, "INSERT OR REPLACE INTO stops VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                 lambda r: (r.get("stop_id", ""), r.get("stop_code", ""), r.get("stop_name", ""),
                            r.get("stop_desc", ""),
                            safe_float(r.get("stop_lat")), safe_float(r.get("stop_lon")), r.get("zone_id", ""),
                            r.get("location_type", ""), r.get("parent_station", ""), r.get("platform_code", ""),
                            get_city_field(r))),
                ("stop_times.txt", "stop_times", 45.0, "INSERT OR REPLACE INTO stop_times VALUES (?,?,?,?,?,?,?)",
                 lambda r: (r.get("trip_id", ""), r.get("stop_id", ""), int(r.get("stop_sequence", "0")),
                            r.get("arrival_time", ""), r.get("departure_time", ""), r.get("pickup_type", ""),
                            r.get("drop_off_type", ""))),
                ("calendar.txt", "calendar", 1.0, "INSERT OR REPLACE INTO calendar VALUES (?,?,?,?,?,?,?,?,?,?)",
                 lambda r: tuple(r.get(k, "") for k in
                                 ("service_id", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday",
                                  "sunday", "start_date", "end_date"))),
                ("calendar_dates.txt", "calendar_dates", 1.0, "INSERT INTO calendar_dates VALUES (?,?,?)",
                 lambda r: (r.get("service_id", ""), r.get("date", ""), r.get("exception_type", ""))),
            ]
            for filename, phase, weight, sql, transform in specs:
                size = sizes.get(filename, 0)
                if not size:
                    log.info("Skipping missing optional GTFS member %s", filename)
                    continue
                base = 1.0 + import_end * cursor / total_size
                span = import_end * size / total_size
                rows = _member_rows(archive, filename, transform)
                _insert_batches(conn, sql, rows, state, phase, base, span, size)
                cursor += size

        state.update(phase="Building trip terminal stops", percent=86.0)
        log.info("Building trip_ends table...")
        conn.execute("""CREATE TABLE trip_ends AS
        SELECT st.trip_id, st.stop_id
        FROM stop_times AS st
                 JOIN (SELECT trip_id, MAX(stop_sequence) AS max_sequence
                       FROM stop_times
                       GROUP BY trip_id) AS last
                      ON last.trip_id = st.trip_id AND last.max_sequence = st.stop_sequence
                     """)
        state.update(phase="Building trip terminal stops", percent=92.0)

        overrides = load_city_overrides(conn)
        state.update(phase="Creating query indexes", percent=93.0)
        log.info("Creating secondary indexes (this may take a few minutes)...")
        for index_number, statement in enumerate(INDEXES.split(";"), start=1):
            statement = statement.strip()
            if not statement:
                continue
            conn.execute(statement)
            # Indexes are built one at a time so progress advances visibly.
            state.update(percent=93.0 + 4.5 * index_number / len([x for x in INDEXES.split(";") if x.strip()]))
        state.update(phase="Analyzing database", percent=98.0)
        conn.execute("PRAGMA analysis_limit=1000")
        conn.execute("ANALYZE")
        conn.commit()
        conn.close()
        conn = None

        # Remove any sidecars before replacing the old database. With journal_mode=OFF
        # these should not normally exist, but clean them defensively.
        for suffix in ("-wal", "-shm"):
            sidecar = Path(str(temp_db) + suffix)
            if sidecar.exists():
                sidecar.unlink()
        if not temp_db.exists() or temp_db.stat().st_size == 0:
            raise RuntimeError("Build produced an empty database")
        # Validate before promoting the new database.
        check = sqlite3.connect(f"file:{temp_db}?mode=ro", uri=True)
        try:
            integrity = check.execute("PRAGMA quick_check").fetchone()[0]
            if integrity != "ok":
                raise RuntimeError(f"SQLite integrity check failed: {integrity}")
            for table in ("routes", "trips", "stops", "stop_times", "trip_ends"):
                check.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone()
        finally:
            check.close()

        # Atomic replacement on the same filesystem; existing DB survives failed builds.
        os.replace(temp_db, DB_FILE)
        state.update(phase="Complete", percent=100.0)
        log.info("Database ready: %s (%.1f MB)", DB_FILE, _file_mb(DB_FILE))
        if overrides:
            log.info("Applied %s city overrides", f"{overrides:,}")
        log.info("Build completed in %s; rows written: %s", _duration(time.monotonic() - state.started),
                 f"{state.snapshot()[2]:,}")
        log.info("If the Cities filter is empty, populate %s with stop_id,city rows.", CITY_OVERRIDES_FILE.name)
    except Exception:
        if conn is not None:
            try:
                conn.rollback()
                conn.close()
            except sqlite3.Error:
                pass
        raise
    finally:
        stop_monitor.set()
        monitor.join(timeout=PROGRESS_INTERVAL + 1)
        if temp_db.exists():
            try:
                temp_db.unlink()
            except OSError:
                pass
