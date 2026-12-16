"""Crash-resilient OVapi GTFS -> SQLite builder for low-memory Raspberry Pi systems.

The builder:
- supports BUILD_MODE=fast (PC throughput) and BUILD_MODE=safe (Pi reliability);
- imports one GTFS member at a time with bounded batches;
- records completed phases so SAFE-mode builds can resume after interruption;
- creates secondary indexes only after the bulk import;
- uses disk-backed SQLite temporary storage and a modest page cache;
- validates the finished database before atomically replacing the live database.

The existing production database is never opened for writing during a build.
"""
from __future__ import annotations

import csv
import io
import logging
import os
import sqlite3
import threading
import time
import zipfile
from pathlib import Path
from typing import Optional

import requests

try:
    import fcntl
except ImportError:  # pragma: no cover - Raspberry Pi OS is Linux
    fcntl = None

BASE_DIR = Path(__file__).resolve().parent
RESOURCES_DIR = BASE_DIR / "resources"
RESOURCES_DIR.mkdir(parents=True, exist_ok=True)

GTFS_URL = "https://gtfs.ovapi.nl/nl/gtfs-nl.zip"
ZIP_FILE = RESOURCES_DIR / "gtfs-nl.zip"
DB_FILE = RESOURCES_DIR / "gtfs_nl.db"
CITY_OVERRIDES_FILE = RESOURCES_DIR / "stop_city_overrides.csv"
USER_AGENT = "OVapi-GTFS-Explorer/1.0 (local personal project)"

# BUILD_MODE=fast is intended for a PC with ample RAM and reliable power.
# BUILD_MODE=safe is intended for low-memory devices such as the Pi Zero 2 W.
BUILD_MODE = os.getenv("BUILD_MODE", "fast").strip().lower()
if BUILD_MODE not in {"fast", "safe"}:
    raise ValueError("BUILD_MODE must be either 'fast' or 'safe'")

_DEFAULT_BATCH_SIZE = "200000" if BUILD_MODE == "fast" else "20000"
_DEFAULT_CACHE_KIB = "131072" if BUILD_MODE == "fast" else "16384"

BATCH_SIZE = max(1_000, int(os.getenv("OVAPI_BATCH_SIZE", _DEFAULT_BATCH_SIZE)))
PROGRESS_INTERVAL = max(0.5, float(os.getenv("OVAPI_PROGRESS_INTERVAL", "2.0")))
# SQLite page cache in KiB. Negative values mean KiB, not pages.
CACHE_KIB = max(4 * 1024, int(os.getenv("OVAPI_SQLITE_CACHE_KIB", _DEFAULT_CACHE_KIB)))

log = logging.getLogger("ovapi.builder")

SCHEMA_STATEMENTS = (
    """CREATE TABLE IF NOT EXISTS routes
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
       )""",
    """CREATE TABLE IF NOT EXISTS trips
       (
           trip_id         TEXT PRIMARY KEY,
           route_id        TEXT NOT NULL,
           service_id      TEXT,
           direction_id    TEXT,
           trip_headsign   TEXT,
           trip_short_name TEXT,
           shape_id        TEXT
       )""",
    """CREATE TABLE IF NOT EXISTS stops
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
       )""",
    """CREATE TABLE IF NOT EXISTS stop_times
       (
           trip_id        TEXT    NOT NULL,
           stop_id        TEXT    NOT NULL,
           stop_sequence  INTEGER NOT NULL,
           arrival_time   TEXT,
           departure_time TEXT,
           pickup_type    TEXT,
           drop_off_type  TEXT,
           PRIMARY KEY (trip_id, stop_sequence)
       ) WITHOUT ROWID""",
    """CREATE TABLE IF NOT EXISTS calendar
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
       )""",
    """CREATE TABLE IF NOT EXISTS calendar_dates
       (
           service_id     TEXT,
           date           TEXT,
           exception_type TEXT
       )""",
    """CREATE TABLE IF NOT EXISTS stop_city_overrides
       (
           stop_id TEXT PRIMARY KEY,
           city    TEXT NOT NULL
       )""",
    """CREATE TABLE IF NOT EXISTS build_meta
       (
           key   TEXT PRIMARY KEY,
           value TEXT NOT NULL
       )""",
)

# Keep indexes in a list so progress and resume state are explicit.
INDEXES = (
    ("idx_routes_number", "CREATE INDEX IF NOT EXISTS idx_routes_number ON routes (route_short_name)"),
    ("idx_routes_type", "CREATE INDEX IF NOT EXISTS idx_routes_type ON routes (route_type)"),
    ("idx_trips_route", "CREATE INDEX IF NOT EXISTS idx_trips_route ON trips (route_id)"),
    ("idx_trips_headsign", "CREATE INDEX IF NOT EXISTS idx_trips_headsign ON trips (trip_headsign)"),
    ("idx_stop_times_stop_trip",
     "CREATE INDEX IF NOT EXISTS idx_stop_times_stop_trip ON stop_times (stop_id, trip_id)"),
    ("idx_stops_name", "CREATE INDEX IF NOT EXISTS idx_stops_name ON stops (stop_name)"),
    ("idx_stops_city", "CREATE INDEX IF NOT EXISTS idx_stops_city ON stops (city)"),
    ("idx_calendar_dates_date", "CREATE INDEX IF NOT EXISTS idx_calendar_dates_date ON calendar_dates (date)"),
    ("idx_trip_ends_trip", "CREATE UNIQUE INDEX IF NOT EXISTS idx_trip_ends_trip ON trip_ends (trip_id)"),
)


class BuildProgress:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.started = time.monotonic()
        self.phase = "Starting"
        self.percent = 0.0
        self.rows = 0
        self.db_path: Optional[Path] = None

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
    """Current process RSS in MB, without requiring psutil."""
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


def _duration(seconds: float) -> str:
    seconds = max(0, int(seconds))
    return f"{seconds // 3600:02d}:{(seconds % 3600) // 60:02d}:{seconds % 60:02d}"


def _progress_monitor(state: BuildProgress, stop: threading.Event) -> None:
    while not stop.wait(PROGRESS_INTERVAL):
        phase, percent, rows, db_path = state.snapshot()
        elapsed = max(0.001, time.monotonic() - state.started)
        rate = rows / elapsed
        mem = _memory_mb()
        mem_text = f"{mem:.0f} MB" if mem is not None else "unavailable"
        log.info(
            "BUILD %5.1f%% | %-32s | rows: %s | avg: %.0f rows/s | RSS: %s | DB: %.0f MB | elapsed: %s",
            percent, phase, f"{rows:,}", rate, mem_text, _file_mb(db_path), _duration(elapsed),
        )


def _fsync_directory(path: Path) -> None:
    """Best-effort directory fsync so the final rename survives power loss."""
    try:
        fd = os.open(str(path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        log.warning("Could not fsync directory %s", path)


def _archive_signature() -> str:
    """Cheap source identity; avoids hashing a potentially large ZIP on the Pi."""
    st = ZIP_FILE.stat()
    override = "missing"
    if CITY_OVERRIDES_FILE.exists():
        ov = CITY_OVERRIDES_FILE.stat()
        override = f"{ov.st_size}:{ov.st_mtime_ns}"
    return f"mode:{BUILD_MODE}|zip:{st.st_size}:{st.st_mtime_ns}|overrides:{override}"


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
            with open(temp_file, "wb", buffering=256 * 1024) as out:
                for chunk in response.iter_content(256 * 1024):
                    if not chunk:
                        continue
                    out.write(chunk)
                    downloaded += len(chunk)
                    if time.monotonic() - last_report >= PROGRESS_INTERVAL:
                        if total:
                            log.info("DOWNLOAD %5.1f%% | %.1f / %.1f MB",
                                     downloaded * 100 / total, downloaded / 1e6, total / 1e6)
                        else:
                            log.info("DOWNLOAD | %.1f MB received", downloaded / 1e6)
                        last_report = time.monotonic()
                out.flush()
                os.fsync(out.fileno())
        if not zipfile.is_zipfile(temp_file):
            raise ValueError("Downloaded file is not a valid ZIP archive")
        os.replace(temp_file, ZIP_FILE)
        _fsync_directory(ZIP_FILE.parent)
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
        try:
            reader = csv.DictReader(text)
            for row in reader:
                yield row, raw.tell(), info.file_size
        finally:
            # TextIOWrapper closes the underlying ZipExtFile.
            text.close()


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


def _meta_get(conn: sqlite3.Connection, key: str) -> Optional[str]:
    row = conn.execute("SELECT value FROM build_meta WHERE key=?", (key,)).fetchone()
    return row[0] if row else None


def _meta_set(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO build_meta(key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, value),
    )


def _phase_done(conn: sqlite3.Connection, phase: str) -> bool:
    return _meta_get(conn, f"done:{phase}") == "1"


def _mark_phase_done(conn: sqlite3.Connection, phase: str) -> None:
    _meta_set(conn, f"done:{phase}", "1")
    conn.commit()


def _configure_connection(conn: sqlite3.Connection) -> None:
    """Apply the selected speed/durability profile.

    FAST deliberately trades crash durability for throughput. If a PC loses
    power or the process is killed mid-write, its .building.db may need to be
    discarded and rebuilt. SAFE uses SQLite's rollback journal and FULL sync.
    """
    if BUILD_MODE == "safe":
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA temp_store=FILE")
        conn.execute("PRAGMA mmap_size=0")
        conn.execute("PRAGMA cache_spill=ON")
        conn.execute("PRAGMA locking_mode=NORMAL")
    else:
        conn.execute("PRAGMA journal_mode=OFF")
        conn.execute("PRAGMA synchronous=OFF")
        conn.execute("PRAGMA temp_store=MEMORY")
        conn.execute("PRAGMA mmap_size=0")
        conn.execute("PRAGMA cache_spill=OFF")
        conn.execute("PRAGMA locking_mode=EXCLUSIVE")

    conn.execute(f"PRAGMA cache_size=-{CACHE_KIB}")
    conn.execute("PRAGMA foreign_keys=OFF")
    conn.execute("PRAGMA busy_timeout=30000")


def _insert_batches(conn, sql, rows, state, phase, base, span, member_size):
    batch = []
    count = 0
    last_update = 0.0

    for values, bytes_read in rows:
        batch.append(values)
        if len(batch) >= BATCH_SIZE:
            conn.executemany(sql, batch)
            # SAFE commits are durable checkpoints. FAST uses synchronous=OFF
            # and journaling=OFF, so commits mostly delimit transactions.
            conn.commit()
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
        conn.commit()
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
    total = 0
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
                    conn.executemany(
                        "INSERT OR REPLACE INTO stop_city_overrides VALUES (?,?)", batch
                    )
                    conn.executemany(
                        "UPDATE stops SET city=? WHERE stop_id=?", [(city, stop) for stop, city in batch]
                    )
                    conn.commit()
                    total += len(batch)
                    batch.clear()

    if batch:
        conn.executemany("INSERT OR REPLACE INTO stop_city_overrides VALUES (?,?)", batch)
        conn.executemany(
            "UPDATE stops SET city=? WHERE stop_id=?", [(city, stop) for stop, city in batch]
        )
        conn.commit()
        total += len(batch)
    return total


def _acquire_build_lock(lock_path: Path):
    """Prevent two builder processes from manipulating the same temporary DB."""
    lock_file = open(lock_path, "a+")
    if fcntl is not None:
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            lock_file.close()
            raise RuntimeError("Another GTFS build is already running")
    return lock_file


def _open_or_create_build_db(temp_db: Path, source_signature: str) -> sqlite3.Connection:
    existed = temp_db.exists() and temp_db.stat().st_size > 0
    conn = sqlite3.connect(temp_db, timeout=30)

    def quarantine_open_database(reason: str) -> sqlite3.Connection:
        nonlocal conn
        try:
            conn.close()
        except Exception:
            pass
        stamp = time.strftime("%Y%m%d-%H%M%S") + f"-{time.time_ns() % 1_000_000_000:09d}"
        quarantine = temp_db.with_name(f"{temp_db.name}.discarded-{stamp}")
        os.replace(temp_db, quarantine)
        for suffix in ("-journal", "-wal", "-shm"):
            sidecar = Path(str(temp_db) + suffix)
            if sidecar.exists():
                try:
                    os.replace(sidecar, Path(str(quarantine) + suffix))
                except OSError:
                    log.warning("Could not preserve SQLite sidecar %s", sidecar)
        log.warning("%s; preserved previous file as %s", reason, quarantine.name)
        conn = sqlite3.connect(temp_db, timeout=30)
        _configure_connection(conn)
        return conn

    try:
        _configure_connection(conn)
        if existed:
            try:
                check_rows = conn.execute("PRAGMA quick_check").fetchall()
                check = "ok" if check_rows == [("ok",)] else "; ".join(
                    str(row[0]) for row in check_rows[:3]
                )
                has_meta = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='build_meta'"
                ).fetchone()
                signature = _meta_get(conn, "source_signature") if has_meta else None
                version = _meta_get(conn, "builder_schema_version") if has_meta else None
            except sqlite3.DatabaseError as exc:
                check, signature, version = f"database error: {exc}", None, None

            if check != "ok":
                conn = quarantine_open_database(
                    f"Existing build database failed quick_check ({check})"
                )
                existed = False
            elif signature != source_signature:
                conn = quarantine_open_database(
                    "GTFS ZIP or city-overrides source changed; partial build cannot be resumed"
                )
                existed = False
            elif version != "2":
                conn = quarantine_open_database(
                    f"Partial build schema version {version!r} is incompatible with version '2'"
                )
                existed = False

        for statement in SCHEMA_STATEMENTS:
            conn.execute(statement)
        conn.commit()

        if not existed:
            _meta_set(conn, "source_signature", source_signature)
            _meta_set(conn, "builder_schema_version", "2")
            conn.commit()

        return conn
    except Exception:
        try:
            conn.close()
        except Exception:
            pass
        raise


def _import_specs(agency_names, default_agency):
    return [
        ("routes.txt", "routes", 9.0, "routes",
         "INSERT OR REPLACE INTO routes VALUES (?,?,?,?,?,?,?,?,?)",
         lambda r: (r.get("route_id", ""), (r.get("agency_id") or "").strip(),
                    agency_names.get((r.get("agency_id") or "").strip(), default_agency),
                    r.get("route_short_name", ""), r.get("route_long_name", ""), r.get("route_desc", ""),
                    r.get("route_type", ""), r.get("route_color", ""), r.get("route_text_color", ""))),
        ("trips.txt", "trips", 18.0, "trips",
         "INSERT OR REPLACE INTO trips VALUES (?,?,?,?,?,?,?)",
         lambda r: (r.get("trip_id", ""), r.get("route_id", ""), r.get("service_id", ""),
                    r.get("direction_id", ""), r.get("trip_headsign", ""), r.get("trip_short_name", ""),
                    r.get("shape_id", ""))),
        ("stops.txt", "stops", 10.0, "stops",
         "INSERT OR REPLACE INTO stops VALUES (?,?,?,?,?,?,?,?,?,?,?)",
         lambda r: (r.get("stop_id", ""), r.get("stop_code", ""), r.get("stop_name", ""),
                    r.get("stop_desc", ""), safe_float(r.get("stop_lat")), safe_float(r.get("stop_lon")),
                    r.get("zone_id", ""), r.get("location_type", ""), r.get("parent_station", ""),
                    r.get("platform_code", ""), get_city_field(r))),
        ("stop_times.txt", "stop_times", 45.0, "stop_times",
         "INSERT OR REPLACE INTO stop_times VALUES (?,?,?,?,?,?,?)",
         lambda r: (r.get("trip_id", ""), r.get("stop_id", ""), int(r.get("stop_sequence", "0")),
                    r.get("arrival_time", ""), r.get("departure_time", ""), r.get("pickup_type", ""),
                    r.get("drop_off_type", ""))),
        ("calendar.txt", "calendar", 1.0, "calendar",
         "INSERT OR REPLACE INTO calendar VALUES (?,?,?,?,?,?,?,?,?,?)",
         lambda r: tuple(r.get(k, "") for k in (
             "service_id", "monday", "tuesday", "wednesday", "thursday",
             "friday", "saturday", "sunday", "start_date", "end_date"))),
        ("calendar_dates.txt", "calendar_dates", 1.0, "calendar_dates",
         "INSERT INTO calendar_dates VALUES (?,?,?)",
         lambda r: (r.get("service_id", ""), r.get("date", ""), r.get("exception_type", ""))),
    ]


def build_database(force: bool = False, force_download: bool = False) -> None:
    if DB_FILE.exists() and not force:
        log.info("Database already exists: %s (use --build to rebuild)", DB_FILE)
        return

    download_gtfs(force=force_download)
    if not zipfile.is_zipfile(ZIP_FILE):
        raise ValueError(f"GTFS archive is missing or invalid: {ZIP_FILE}")

    temp_db = DB_FILE.with_name(DB_FILE.stem + ".building" + DB_FILE.suffix)
    lock_file = _acquire_build_lock(DB_FILE.with_name(DB_FILE.name + ".build.lock"))
    state = BuildProgress()
    state.db_path = temp_db
    stop_monitor = threading.Event()
    monitor = threading.Thread(
        target=_progress_monitor, args=(state, stop_monitor),
        name="build-progress", daemon=True,
    )
    monitor.start()
    conn = None
    promoted = False

    try:
        source_signature = _archive_signature()
        # An interrupted build is resumed even when --build/force is supplied.
        # To deliberately discard a partial build, set OVAPI_DISCARD_BUILD=1.
        if os.getenv("OVAPI_DISCARD_BUILD", "0") == "1" and temp_db.exists():
            log.warning("OVAPI_DISCARD_BUILD=1: discarding previous partial build")
            for suffix in ("", "-journal", "-wal", "-shm"):
                candidate = Path(str(temp_db) + suffix)
                if candidate.exists():
                    candidate.unlink()

        conn = _open_or_create_build_db(temp_db, source_signature)
        log.info(
            "Starting/resuming database build; mode=%s, batch=%s, SQLite cache=%s MiB",
            BUILD_MODE.upper(), f"{BATCH_SIZE:,}", CACHE_KIB // 1024,
        )
        if BUILD_MODE == "fast":
            log.warning(
                "FAST mode disables SQLite journaling and sync for maximum build speed. "
                "Use only on a PC; an interrupted build may need to be discarded."
            )

        with zipfile.ZipFile(ZIP_FILE) as archive:
            sizes = {}
            for name in ("routes.txt", "trips.txt", "stops.txt", "stop_times.txt",
                         "calendar.txt", "calendar_dates.txt"):
                member = archive_member(archive, name)
                sizes[name] = archive.getinfo(member).file_size if member else 0
            total_size = sum(s for s in sizes.values() if s) or 1
            import_end = 84.0
            consumed_size = 0.0

            agency_names = {}
            for row, _, _ in _iter_rows(archive, "agency.txt") or ():
                agency_names[(row.get("agency_id") or "").strip()] = (
                        row.get("agency_name") or "Unknown"
                ).strip()
            default_agency = (
                next(iter(agency_names.values()))
                if len(agency_names) == 1 and "" in agency_names else "Unknown"
            )

            for filename, phase, weight, table, sql, transform in _import_specs(
                    agency_names, default_agency
            ):
                size = sizes.get(filename, 0)
                if not size:
                    log.info("Skipping missing optional GTFS member %s", filename)
                    continue

                base = 1.0 + import_end * consumed_size / total_size
                span = import_end * size / total_size
                if _phase_done(conn, f"import:{filename}"):
                    log.info("RESUME: already imported %s; skipping", filename)
                else:
                    log.info("Importing %s (interrupted imports are restarted table-by-table)", filename)
                    # If a reboot interrupted this member, discard its partial rows
                    # and replay just this member. Completed earlier members stay intact.
                    conn.execute(f"DELETE FROM {table}")
                    conn.commit()
                    rows = _member_rows(archive, filename, transform)
                    _insert_batches(conn, sql, rows, state, phase, base, span, size)
                    _mark_phase_done(conn, f"import:{filename}")
                consumed_size += size
                state.update(phase=phase, percent=base + span)

        if not _phase_done(conn, "trip_ends"):
            state.update(phase="Building trip terminal stops", percent=86.0)
            log.info("Building trip_ends table...")
            conn.execute("DROP TABLE IF EXISTS trip_ends")
            conn.execute("""CREATE TABLE trip_ends AS
            SELECT st.trip_id, st.stop_id
            FROM stop_times AS st
                     JOIN (SELECT trip_id, MAX(stop_sequence) AS max_sequence
                           FROM stop_times
                           GROUP BY trip_id) AS last
                          ON last.trip_id = st.trip_id
                              AND last.max_sequence = st.stop_sequence
                         """)
            conn.commit()
            _mark_phase_done(conn, "trip_ends")
        else:
            log.info("RESUME: trip_ends already built")

        if not _phase_done(conn, "city_overrides"):
            state.update(phase="Applying city overrides", percent=92.0)
            # Clear the override lookup table; reapplying the CSV is idempotent.
            conn.execute("DELETE FROM stop_city_overrides")
            conn.commit()
            overrides = load_city_overrides(conn)
            _mark_phase_done(conn, "city_overrides")
        else:
            overrides = conn.execute("SELECT COUNT(*) FROM stop_city_overrides").fetchone()[0]
            log.info("RESUME: city overrides already applied")

        total_indexes = len(INDEXES)
        for index_number, (name, statement) in enumerate(INDEXES, start=1):
            if _phase_done(conn, f"index:{name}"):
                log.info("RESUME: index %s already complete (%s/%s)", name, index_number, total_indexes)
                continue

            state.update(
                phase=f"Index {index_number}/{total_indexes}: {name}",
                percent=93.0 + 4.5 * (index_number - 1) / total_indexes,
            )
            log.info("Creating index %s (%s/%s)...", name, index_number, total_indexes)
            started = time.monotonic()
            conn.execute(statement)
            conn.commit()
            _mark_phase_done(conn, f"index:{name}")
            log.info("Created index %s in %s", name, _duration(time.monotonic() - started))
            state.update(percent=93.0 + 4.5 * index_number / total_indexes)

        if not _phase_done(conn, "analyze"):
            state.update(phase="Analyzing database", percent=98.0)
            log.info("Analyzing database statistics...")
            conn.execute("PRAGMA analysis_limit=1000")
            conn.execute("ANALYZE")
            conn.commit()
            _mark_phase_done(conn, "analyze")

        state.update(phase="Finalizing database", percent=99.0)
        conn.execute("PRAGMA optimize")
        conn.commit()
        conn.close()
        conn = None

        if not temp_db.exists() or temp_db.stat().st_size == 0:
            raise RuntimeError("Build produced an empty database")

        log.info("Running full SQLite integrity check; this can take a while...")
        check = sqlite3.connect(f"file:{temp_db}?mode=ro", uri=True, timeout=30)
        try:
            result = check.execute("PRAGMA integrity_check").fetchone()[0]
            if result != "ok":
                raise RuntimeError(f"SQLite integrity check failed: {result}")
            for table in ("routes", "trips", "stops", "stop_times", "trip_ends"):
                if check.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone() is None:
                    raise RuntimeError(f"Required table is empty: {table}")
        finally:
            check.close()

        # Flush the completed file before atomically replacing the live DB.
        with open(temp_db, "rb") as f:
            os.fsync(f.fileno())
        os.replace(temp_db, DB_FILE)
        _fsync_directory(DB_FILE.parent)
        promoted = True

        state.update(phase="Complete", percent=100.0)
        log.info("Database ready: %s (%.1f MB)", DB_FILE, _file_mb(DB_FILE))
        log.info("Applied %s city overrides", f"{overrides:,}")
        log.info(
            "Build completed in %s; rows written this run: %s",
            _duration(time.monotonic() - state.started),
            f"{state.snapshot()[2]:,}",
        )
        log.info("If the Cities filter is empty, populate %s with stop_id,city rows.",
                 CITY_OVERRIDES_FILE.name)

    except Exception:
        if conn is not None:
            try:
                conn.rollback()
                conn.close()
            except sqlite3.Error:
                pass
        # Deliberately preserve the .building.db file for the next run to resume.
        log.exception("GTFS build failed; partial build retained at %s", temp_db)
        raise
    finally:
        stop_monitor.set()
        monitor.join(timeout=PROGRESS_INTERVAL + 1)
        try:
            lock_file.close()
        except Exception:
            pass

    if not promoted:
        log.warning("Build was not promoted; the existing production database was left untouched.")
