//! Read-only access to the timetable database.

mod queries;

use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
    time::{Instant, SystemTime},
};

use rusqlite::{Connection, ErrorCode, OpenFlags};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{
    config::QueryConfig,
    domain::departures::ServiceWindow,
    power::{Mode, Power},
};

pub use queries::{
    City, DepartureDetails, DepartureFilter, Destination, DestinationCount, Direction, Line,
    ServiceCalendar, Stop, StopMatch,
};

const REQUIRED_TABLES: [&str; 7] = [
    "routes",
    "trips",
    "stops",
    "stop_times",
    "calendar",
    "calendar_dates",
    "trip_ends",
];

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("timetable database not found: {0}; run with --build first")]
    Missing(PathBuf),
    #[error("timetable database {0} has no {1} table; rebuild it with --build")]
    Incomplete(PathBuf, &'static str),
    #[error("too many timetable queries are waiting")]
    Busy,
    #[error("timetable query exceeded its time limit")]
    Timeout,
    #[error("timetable query failed: {0}")]
    Sqlite(rusqlite::Error),
    #[error("timetable query task failed: {0}")]
    Task(#[from] tokio::task::JoinError),
}

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        match error.sqlite_error_code() {
            Some(ErrorCode::OperationInterrupted) => Self::Timeout,
            _ => Self::Sqlite(error),
        }
    }
}

/// Distinguishes one build of the database file from the next.
type FileVersion = (u64, Option<SystemTime>);
type CachedCalendar = Option<(FileVersion, ServiceWindow, Arc<ServiceCalendar>)>;

/// Hands out short-lived connections and limits how many run at once.
///
/// Opening per request means a rebuilt database is used immediately and no
/// idle handle blocks replacing the file on Windows.
#[derive(Clone)]
pub struct Store {
    path: Arc<Path>,
    config: QueryConfig,
    permits: Arc<Semaphore>,
    calendar: Arc<Mutex<CachedCalendar>>,
}

impl Store {
    /// Checks that the database exists and has the expected tables.
    pub fn open(path: &Path, config: &QueryConfig) -> Result<Self, StoreError> {
        let store = Self {
            path: path.into(),
            config: config.clone(),
            permits: Arc::new(Semaphore::new(config.max_concurrent)),
            calendar: Arc::default(),
        };
        let db = store.connect()?;
        for table in REQUIRED_TABLES {
            if !db.connection.table_exists(None, table)? {
                return Err(StoreError::Incomplete(path.into(), table));
            }
        }
        Ok(store)
    }

    /// Runs `query` on a blocking thread, so SQLite never stalls the server.
    pub async fn run<T, F>(&self, query: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&Db) -> Result<T, StoreError> + Send + 'static,
    {
        let waiting = self.permits.clone().acquire_owned();
        let permit = tokio::time::timeout(self.config.timeout, waiting)
            .await
            .map_err(|_| StoreError::Busy)?
            .map_err(|_| StoreError::Busy)?;
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            // Held until the work ends, even if the client disconnects.
            let _permit = permit;
            query(&store.connect()?)
        })
        .await?
    }

    /// Frees the cached calendar whenever the server starts hibernating.
    pub async fn release_on_hibernate(self, power: Power) {
        loop {
            power.until(Mode::Hibernating).await;
            *self.calendar.lock().unwrap_or_else(PoisonError::into_inner) = None;
            power.until(Mode::Active).await;
        }
    }

    /// Waits until no query runs. New ones wait until the result is dropped.
    pub async fn pause(&self) -> Result<OwnedSemaphorePermit, StoreError> {
        let all = u32::try_from(self.config.max_concurrent).map_err(|_| StoreError::Busy)?;
        let permits = self.permits.clone().acquire_many_owned(all).await;
        permits.map_err(|_| StoreError::Busy)
    }

    fn connect(&self) -> Result<Db, StoreError> {
        let metadata = std::fs::metadata(&self.path)
            .map_err(|_| StoreError::Missing(self.path.to_path_buf()))?;
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let mut connection = Connection::open_with_flags(&self.path, flags)?;
        let deadline = Instant::now() + self.config.timeout;
        connection.progress_handler(10_000, Some(move || Instant::now() >= deadline))?;
        Ok(Db {
            connection,
            version: (metadata.len(), metadata.modified().ok()),
            calendar: self.calendar.clone(),
        })
    }
}

/// An open connection; the queries themselves live in [`queries`].
pub struct Db {
    connection: Connection,
    version: FileVersion,
    calendar: Arc<Mutex<CachedCalendar>>,
}

impl Db {
    /// Which services run on which days. Cached, because every departure
    /// request needs it and it changes only at midnight or after a rebuild.
    fn service_calendar(&self, window: ServiceWindow) -> Result<Arc<ServiceCalendar>, StoreError> {
        let lock = || self.calendar.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((version, cached, calendar)) = &*lock()
            && *version == self.version
            && *cached == window
        {
            return Ok(calendar.clone());
        }
        let calendar = Arc::new(self.load_service_calendar(window)?);
        *lock() = Some((self.version, window, calendar.clone()));
        Ok(calendar)
    }
}
