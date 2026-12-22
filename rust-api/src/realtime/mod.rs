//! Live trip updates: a background poller and the latest decoded feed.

mod feed;
mod poller;

use std::sync::{Arc, PoisonError, RwLock};

use serde::Serialize;

use crate::config::RealtimeConfig;

pub use feed::{DepartureKey, Prediction, Snapshot};

/// The latest feed plus polling statistics. Cheap to clone.
#[derive(Clone)]
pub struct Realtime {
    config: Arc<RealtimeConfig>,
    state: Arc<RwLock<State>>,
}

#[derive(Default)]
struct State {
    snapshot: Arc<Snapshot>,
    hibernating: bool,
    etag: Option<String>,
    last_modified: Option<String>,
    last_success: Option<i64>,
    last_changed: Option<i64>,
    last_error: Option<String>,
    last_status_code: Option<u16>,
    download_bytes: usize,
    refresh_count: u64,
    unchanged_count: u64,
    failed_count: u64,
}

#[derive(Debug, Serialize)]
pub struct Status {
    enabled: bool,
    feed_url: String,
    poll_interval_seconds: u64,
    trip_updates: usize,
    cached_keys: usize,
    pub last_success_age_seconds: Option<i64>,
    last_changed_age_seconds: Option<i64>,
    last_status_code: Option<u16>,
    refresh_count: u64,
    unchanged_count: u64,
    failed_count: u64,
    download_bytes: usize,
    etag: Option<String>,
    last_modified: Option<String>,
    last_error: Option<String>,
}

impl Realtime {
    pub fn new(config: RealtimeConfig) -> Self {
        Self {
            config: Arc::new(config),
            state: Arc::default(),
        }
    }

    pub fn snapshot(&self) -> Arc<Snapshot> {
        self.read(|state| state.snapshot.clone())
    }

    /// Replaces the cache with a newly downloaded feed.
    pub fn store(&self, snapshot: Snapshot, bytes: usize, now: i64) {
        self.write(|state| {
            state.snapshot = Arc::new(snapshot);
            state.last_success = Some(now);
            state.last_changed = Some(now);
            state.last_status_code = Some(200);
            state.last_error = None;
            state.download_bytes = bytes;
            state.refresh_count += 1;
        });
    }

    /// Frees the cached feed. Forgetting its version makes the next request
    /// fetch it in full.
    fn hibernate(&self) {
        self.write(|state| {
            *state = State {
                hibernating: true,
                refresh_count: state.refresh_count,
                unchanged_count: state.unchanged_count,
                failed_count: state.failed_count,
                ..State::default()
            };
        });
    }

    fn wake(&self) {
        self.write(|state| state.hibernating = false);
    }

    pub fn status(&self, now: i64) -> Status {
        self.read(|state| Status {
            enabled: !state.hibernating,
            feed_url: self.config.feed_url.clone(),
            poll_interval_seconds: self.config.poll_interval.as_secs(),
            trip_updates: state.snapshot.trip_updates,
            cached_keys: state.snapshot.cached_keys,
            last_success_age_seconds: state.last_success.map(|at| now - at),
            last_changed_age_seconds: state.last_changed.map(|at| now - at),
            last_status_code: state.last_status_code,
            refresh_count: state.refresh_count,
            unchanged_count: state.unchanged_count,
            failed_count: state.failed_count,
            download_bytes: state.download_bytes,
            etag: state.etag.clone(),
            last_modified: state.last_modified.clone(),
            last_error: state.last_error.clone(),
        })
    }

    // Every update leaves the state consistent, so a poisoned lock is usable.
    fn read<T>(&self, f: impl FnOnce(&State) -> T) -> T {
        f(&self.state.read().unwrap_or_else(PoisonError::into_inner))
    }

    fn write(&self, f: impl FnOnce(&mut State)) {
        f(&mut self.state.write().unwrap_or_else(PoisonError::into_inner));
    }
}
