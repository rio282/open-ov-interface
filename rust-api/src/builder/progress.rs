use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

/// Logs import progress at a fixed interval.
pub struct Progress {
    interval: Duration,
    started: Instant,
    last_report: Instant,
    rows: u64,
    database: PathBuf,
}

impl Progress {
    pub fn new(interval: Duration, database: &Path) -> Self {
        let now = Instant::now();
        Self {
            interval,
            started: now,
            last_report: now,
            rows: 0,
            database: database.into(),
        }
    }

    /// Records one imported row. `position` and `size` are bytes of `file`.
    pub fn row(&mut self, file: &str, position: u64, size: u64) {
        self.rows += 1;
        // Reading the clock for every one of 18 million rows is wasteful.
        if !self.rows.is_multiple_of(1024) || self.last_report.elapsed() < self.interval {
            return;
        }
        self.last_report = Instant::now();
        let seconds = self.started.elapsed().as_secs_f64();
        tracing::info!(
            file,
            percent = position * 100 / size.max(1),
            rows = self.rows,
            rows_per_second = (self.rows as f64 / seconds) as u64,
            database_mb = std::fs::metadata(&self.database).map_or(0, |m| m.len() / 1_000_000),
            "importing"
        );
    }
}
