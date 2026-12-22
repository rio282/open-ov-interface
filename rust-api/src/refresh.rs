//! Keeps the timetable current while the server runs.
//!
//! Every night this asks OVapi for a newer timetable, builds it next to the live
//! database and swaps the two. Until then, and after any failure, the server
//! keeps using the database it has.

use std::{cmp, fs, thread, time::Duration};

use anyhow::Context;
use jiff::{SignedDuration, Timestamp, ToSpan, ZonedDateTime, civil::Time};
use tokio::sync::oneshot;

use crate::{
    builder::{self, Origin, Paths},
    config::BuilderConfig,
    domain::time,
    power::{Mode, Power},
    store::Store,
};

const FIRST_RETRY: SignedDuration = SignedDuration::from_hours(1);

/// Runs until the server stops, or until the database turns out not to be ours.
pub async fn run(store: Store, paths: Paths, config: BuilderConfig, at: Time, power: Power) {
    let mut due = first_check(&paths, Timestamp::now(), at);
    let mut retry = FIRST_RETRY;
    loop {
        // The live database may belong to the Python version, whose files must
        // never be replaced.
        if let Ok(Origin::Foreign) = builder::origin(&paths) {
            tracing::warn!(
                database = %paths.database.display(),
                "the timetable is not refreshed automatically: this program did not build the database"
            );
            return;
        }
        if Timestamp::now() < due {
            tracing::info!(next = %time::local(due), "next timetable check");
        }
        wait_until(due).await;
        // A check that comes up while hibernating happens on waking.
        power.until(Mode::Active).await;

        let result = refresh(&store, &paths, &config).await;
        due = next_check(Timestamp::now(), at);
        match result {
            Ok(true) => tracing::info!("now using the new timetable"),
            Ok(false) => tracing::info!("the timetable is up to date"),
            Err(error) => {
                tracing::error!(
                    error = format!("{error:#}"),
                    "timetable refresh failed; keeping the current timetable"
                );
                due = cmp::min(due, Timestamp::now() + retry);
                retry *= 2;
                continue;
            }
        }
        retry = FIRST_RETRY;
    }
}

/// Fetches and installs a newer timetable. Returns whether there was one.
pub async fn refresh(store: &Store, paths: &Paths, config: &BuilderConfig) -> anyhow::Result<bool> {
    // Checked again here, right before anything is written.
    match builder::origin(paths)? {
        Origin::Foreign => anyhow::bail!("this program did not build the database"),
        Origin::Outdated | Origin::Current => {}
    }
    builder::update_archive(&paths.archive, config, false).await?;
    if builder::origin(paths)? == Origin::Current {
        return Ok(false);
    }

    let built = in_background({
        let (paths, config) = (paths.clone(), config.clone());
        move || builder::prepare(&paths, &config)
    })
    .await?;
    // Windows cannot replace a file that is open, so no query may run now.
    let _paused = store.pause().await?;
    in_background(move || built.publish()).await?;
    Ok(true)
}

/// Runs `work` on its own thread. Unlike a Tokio blocking task, that does not
/// hold up shutdown; the builder can resume after being cut off.
async fn in_background<T, F>(work: F) -> anyhow::Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> anyhow::Result<T> + Send + 'static,
{
    let (sender, receiver) = oneshot::channel();
    thread::Builder::new()
        .name("timetable-build".into())
        .spawn(move || sender.send(work()))?;
    receiver.await.context("the timetable build crashed")?
}

/// Catches up right away if the last download predates the latest scheduled
/// check, for example because the computer was off, or if a build is unfinished.
fn first_check(paths: &Paths, now: Timestamp, at: Time) -> Timestamp {
    let downloaded = fs::metadata(&paths.archive)
        .and_then(|metadata| metadata.modified())
        .ok()
        .and_then(|modified| Timestamp::try_from(modified).ok());
    let current = matches!(builder::origin(paths), Ok(Origin::Current));
    match downloaded {
        Some(downloaded) if current && next_check(downloaded, at) > now => next_check(now, at),
        _ => now,
    }
}

/// The first time after `now` that a Dutch clock shows `at`.
fn next_check(now: Timestamp, at: Time) -> Timestamp {
    let local = time::local(now);
    let on = |day: &ZonedDateTime| day.with().time(at).build().map(|time| time.timestamp());
    let candidates = [Ok(local.clone()), local.checked_add(1.day())];
    candidates
        .into_iter()
        .flatten()
        .filter_map(|day| on(&day).ok())
        .find(|time| *time > now)
        .unwrap_or(now + SignedDuration::from_hours(24))
}

/// Looks at the clock every minute, because a sleeping computer stops timers.
async fn wait_until(due: Timestamp) {
    while let Ok(remaining) = Duration::try_from(due.duration_since(Timestamp::now()))
        && !remaining.is_zero()
    {
        tokio::time::sleep(remaining.min(Duration::from_secs(60))).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checks_happen_at_the_same_dutch_time_every_day() {
        let at = jiff::civil::time(4, 0, 0, 0);
        for (now, expected) in [
            // Winter: 04:00 is 03:00 UTC.
            ("2026-12-22T02:59:59Z", "2026-12-22T03:00:00Z"),
            ("2026-12-22T03:00:00Z", "2026-12-23T03:00:00Z"),
            ("2026-12-31T23:30:00Z", "2027-01-01T03:00:00Z"),
            // The clock goes forward on 28 March 2027 and back on 31 October.
            ("2027-03-27T12:00:00Z", "2027-03-28T02:00:00Z"),
            ("2027-10-30T12:00:00Z", "2027-10-31T03:00:00Z"),
        ] {
            let next = next_check(now.parse().unwrap(), at);
            assert_eq!(next, expected.parse().unwrap(), "after {now}");
        }
        // 02:30 does not exist on 28 March 2027; the check still happens once.
        let at = jiff::civil::time(2, 30, 0, 0);
        let next = next_check("2027-03-27T12:00:00Z".parse().unwrap(), at);
        assert_eq!(next, "2027-03-28T01:30:00Z".parse().unwrap());
    }
}
