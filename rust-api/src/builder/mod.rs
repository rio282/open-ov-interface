//! Turns the GTFS archive into the SQLite database the API reads.
//!
//! The import writes to a separate file and records each finished phase, so an
//! interrupted build resumes. The live database is replaced only after an
//! integrity check, in one rename.

mod archive;
mod import;
mod progress;
mod schema;

use std::{
    fs::{self, File, OpenOptions, TryLockError},
    path::{Path, PathBuf},
    time::{Instant, UNIX_EPOCH},
};

use anyhow::{Context, bail, ensure};
use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension};

use self::{archive::Archive, progress::Progress};
use crate::config::{BuildMode, BuilderConfig};

pub use archive::{download, update as update_archive};

/// Changing the schema or the import must change this, so that a partial build
/// from another version is not resumed.
const SCHEMA_VERSION: &str = "rust-1";
/// Marks every database made by this program, whatever its version.
const OWN_PREFIX: &str = "rust-";
/// SQLite keeps unfinished work in these files next to the database.
const SIDECARS: [&str; 3] = ["-journal", "-wal", "-shm"];

/// Files the builder works with, all in the data directory.
#[derive(Debug, Clone)]
pub struct Paths {
    pub archive: PathBuf,
    pub database: PathBuf,
    pub city_overrides: PathBuf,
}

impl Paths {
    pub fn in_dir(dir: &Path) -> Self {
        Self {
            archive: dir.join("gtfs-nl.zip"),
            database: dir.join("gtfs_nl.db"),
            city_overrides: dir.join("stop_city_overrides.csv"),
        }
    }

    fn partial(&self) -> PathBuf {
        self.database.with_extension("building.db")
    }
}

/// Where the live database came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    /// Another program, such as the Python version of this API.
    Foreign,
    /// This program, but from other source files or by an older version.
    Outdated,
    /// This program, from the current source files.
    Current,
}

pub fn origin(paths: &Paths) -> anyhow::Result<Origin> {
    let connection =
        Connection::open_with_flags(&paths.database, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let signature = if connection.table_exists(None, "build_meta")? {
        meta(&connection, "source_signature")?
    } else {
        None
    };
    Ok(match signature {
        Some(own) if own.starts_with(OWN_PREFIX) => {
            // The build mode does not affect the contents.
            let same_version = own.split('|').next() == Some(SCHEMA_VERSION);
            if same_version && own.ends_with(&source_files(paths)?) {
                Origin::Current
            } else {
                Origin::Outdated
            }
        }
        _ => Origin::Foreign,
    })
}

/// Builds the database and replaces the live one when it is complete.
pub fn build(paths: &Paths, config: &BuilderConfig) -> anyhow::Result<()> {
    prepare(paths, config)?.publish()
}

/// A complete, checked database that is not live yet. Holds the build lock.
pub struct Built {
    paths: Paths,
    started: Instant,
    _lock: File,
}

/// Does all the slow work of a build without touching the live database.
pub fn prepare(paths: &Paths, config: &BuilderConfig) -> anyhow::Result<Built> {
    let started = Instant::now();
    let lock = lock(&paths.archive)?;
    let partial = paths.partial();
    if config.discard_partial && partial.exists() {
        tracing::warn!("OVAPI_DISCARD_BUILD=1: discarding the previous partial build");
        remove_database(&partial)?;
    }
    if config.mode == BuildMode::Fast {
        tracing::warn!(
            "fast mode turns off SQLite journaling; an interrupted build may have to start over"
        );
    }

    let mut connection = open_partial(&partial, &source_signature(paths, config)?, config)?;
    let filled = fill(&mut connection, paths, config, &partial);
    connection.close().map_err(|(_, error)| error)?;
    if let Err(error) = filled {
        if is_disk_full(&error) {
            // Keeping it would leave the disk full until the next attempt.
            remove_database(&partial)?;
            return Err(error.context("not enough disk space to build the database"));
        }
        return Err(error.context(format!(
            "build failed; the partial build is kept at {}",
            partial.display()
        )));
    }

    tracing::info!("checking database integrity; this can take a while");
    verify(&partial)?;
    // Windows only flushes files that were opened for writing.
    OpenOptions::new().write(true).open(&partial)?.sync_all()?;
    Ok(Built {
        paths: paths.clone(),
        started,
        _lock: lock,
    })
}

impl Built {
    /// Replaces the live database, in one quick rename.
    pub fn publish(self) -> anyhow::Result<()> {
        let database = &self.paths.database;
        fs::rename(self.paths.partial(), database).with_context(|| {
            format!(
                "cannot replace {}; is another program using it?",
                database.display()
            )
        })?;
        sync_parent(database);
        tracing::info!(
            database = %database.display(),
            megabytes = fs::metadata(database)?.len() / 1_000_000,
            seconds = self.started.elapsed().as_secs(),
            "database ready"
        );
        Ok(())
    }
}

fn is_disk_full(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<rusqlite::Error>()
            .and_then(rusqlite::Error::sqlite_error_code)
            == Some(ErrorCode::DiskFull)
    })
}

fn fill(
    connection: &mut Connection,
    paths: &Paths,
    config: &BuilderConfig,
    partial: &Path,
) -> anyhow::Result<()> {
    let mut progress = Progress::new(config.progress_interval, partial);
    let mut archive = Archive::open(&paths.archive)?;
    let agencies = import::agencies(&mut archive)?;
    for table in &import::TABLES {
        phase(
            connection,
            &format!("import:{}", table.file),
            |connection| {
                import::table(
                    connection,
                    &mut archive,
                    table,
                    &agencies,
                    config.batch_size,
                    &mut progress,
                )
            },
        )?;
    }
    phase(connection, "trip_ends", |connection| {
        tracing::info!("finding the last stop of every trip");
        Ok(connection.execute_batch(schema::TRIP_ENDS)?)
    })?;
    phase(connection, "city_overrides", |connection| {
        import::city_overrides(connection, &paths.city_overrides)
    })?;
    for (name, statement) in schema::INDEXES {
        phase(connection, &format!("index:{name}"), |connection| {
            tracing::info!(name, "creating index");
            Ok(connection.execute_batch(statement)?)
        })?;
    }
    phase(connection, "analyze", |connection| {
        tracing::info!("collecting query statistics");
        Ok(connection.execute_batch("PRAGMA analysis_limit=1000; ANALYZE;")?)
    })
}

/// Runs one step unless an earlier, interrupted build already finished it.
fn phase(
    connection: &mut Connection,
    name: &str,
    step: impl FnOnce(&mut Connection) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let key = format!("done:{name}");
    if meta(connection, &key)?.is_some() {
        tracing::info!(phase = name, "already done; skipping");
        return Ok(());
    }
    step(connection).with_context(|| format!("phase {name} failed"))?;
    set_meta(connection, &key, "1")?;
    Ok(())
}

fn meta(connection: &Connection, key: &str) -> rusqlite::Result<Option<String>> {
    connection
        .query_row("SELECT value FROM build_meta WHERE key=?", [key], |row| {
            row.get(0)
        })
        .optional()
}

fn set_meta(connection: &Connection, key: &str, value: &str) -> rusqlite::Result<usize> {
    connection.execute(
        "INSERT OR REPLACE INTO build_meta VALUES (?, ?)",
        [key, value],
    )
}

/// Prevents two builds from writing the same partial database. The lock ends
/// when the file is closed, also after a crash.
/// Keeps two processes from downloading or building in the same folder.
fn lock(archive: &Path) -> anyhow::Result<File> {
    let path = &archive.with_file_name("gtfs_nl.db.build.lock");
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)
        .with_context(|| format!("cannot open {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => bail!("another GTFS build is already running"),
        Err(TryLockError::Error(error)) => Err(error).context("cannot lock the build"),
    }
}

/// Identifies the input by size and time; hashing 250 MB is slow on a Pi.
fn source_signature(paths: &Paths, config: &BuilderConfig) -> anyhow::Result<String> {
    let files = source_files(paths)?;
    Ok(format!("{SCHEMA_VERSION}|mode:{:?}|{files}", config.mode))
}

fn source_files(paths: &Paths) -> anyhow::Result<String> {
    let stamp = |path: &Path| -> anyhow::Result<String> {
        let metadata = fs::metadata(path)?;
        let modified = metadata.modified()?.duration_since(UNIX_EPOCH)?.as_nanos();
        Ok(format!("{}:{modified}", metadata.len()))
    };
    let archive = stamp(&paths.archive)
        .with_context(|| format!("cannot read {}", paths.archive.display()))?;
    let overrides = if paths.city_overrides.exists() {
        stamp(&paths.city_overrides)?
    } else {
        "missing".into()
    };
    Ok(format!("zip:{archive}|overrides:{overrides}"))
}

fn open_partial(
    path: &Path,
    signature: &str,
    config: &BuilderConfig,
) -> anyhow::Result<Connection> {
    if path.exists() {
        match resume(path, signature, config) {
            Ok(connection) => {
                tracing::info!("resuming the interrupted build");
                return Ok(connection);
            }
            Err(reason) if config.keep_unusable => set_aside(path, &reason)?,
            Err(reason) => {
                tracing::warn!(%reason, "deleting a partial build that cannot be resumed");
                remove_database(path)?;
            }
        }
    }
    let connection = configured(path, config)?;
    connection.execute_batch(schema::TABLES)?;
    set_meta(&connection, "source_signature", signature)?;
    Ok(connection)
}

fn resume(path: &Path, signature: &str, config: &BuilderConfig) -> anyhow::Result<Connection> {
    let connection = configured(path, config)?;
    let check: String = connection.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
    ensure!(check == "ok", "partial build is damaged: {check}");
    ensure!(
        meta(&connection, "source_signature")?.as_deref() == Some(signature),
        "the source files, build mode or program version changed"
    );
    Ok(connection)
}

/// Keeps an unusable partial build under another name, as the Python builder did.
fn set_aside(path: &Path, reason: &anyhow::Error) -> anyhow::Result<()> {
    let stamp = jiff::Timestamp::now().as_millisecond();
    let target = PathBuf::from(format!("{}.discarded-{stamp}", path.display()));
    fs::rename(path, &target)?;
    for suffix in SIDECARS {
        let sidecar = with_suffix(path, suffix);
        if sidecar.exists() {
            fs::rename(sidecar, with_suffix(&target, suffix))?;
        }
    }
    tracing::warn!(%reason, kept_as = %target.display(), "cannot resume the partial build; starting over");
    Ok(())
}

fn configured(path: &Path, config: &BuilderConfig) -> rusqlite::Result<Connection> {
    let connection = Connection::open(path)?;
    connection.execute_batch(match config.mode {
        BuildMode::Safe => {
            "PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; PRAGMA temp_store=FILE;"
        }
        BuildMode::Fast => {
            "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA temp_store=MEMORY;
             PRAGMA cache_spill=OFF; PRAGMA locking_mode=EXCLUSIVE;"
        }
    })?;
    // A negative size is in KiB rather than pages.
    connection.pragma_update(None, "cache_size", -i64::from(config.cache_kib))?;
    Ok(connection)
}

fn verify(path: &Path) -> anyhow::Result<()> {
    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    // Unlike `integrity_check`, this does not look up every index entry in its
    // table: 18 million random reads, to verify indexes that were just created.
    let check: String = connection.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
    ensure!(check == "ok", "database integrity check failed: {check}");
    for table in ["routes", "trips", "stops", "stop_times", "trip_ends"] {
        let filled: bool = connection.query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM {table})"),
            [],
            |row| row.get(0),
        )?;
        ensure!(filled, "required table is empty: {table}");
    }
    Ok(())
}

/// Makes a rename survive power loss. Windows cannot flush a directory.
fn sync_parent(path: &Path) {
    if cfg!(unix)
        && let Some(parent) = path.parent()
        && let Err(error) = File::open(parent).and_then(|dir| dir.sync_all())
    {
        tracing::warn!(%error, "could not flush the data directory");
    }
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

fn remove_database(path: &Path) -> std::io::Result<()> {
    fs::remove_file(path)?;
    for sidecar in SIDECARS.map(|suffix| with_suffix(path, suffix)) {
        if sidecar.exists() {
            fs::remove_file(sidecar)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_disk_is_recognised_through_added_context() {
        let connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch("PRAGMA max_page_count=2; CREATE TABLE t(x)")
            .unwrap();
        let full = connection.execute("INSERT INTO t VALUES (zeroblob(100000))", []);
        let error = full.context("importing").unwrap_err();
        assert!(is_disk_full(&error), "{error:#}");
        assert!(!is_disk_full(&anyhow::anyhow!("another problem")));
    }
}
