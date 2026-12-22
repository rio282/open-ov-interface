//! GTFS clock times and Dutch local time.

use std::sync::LazyLock;

use jiff::{
    SignedDuration, Timestamp, ZonedDateTime,
    civil::{Date, DateTime},
    tz::{Offset, TimeZone},
};

pub const TIMEZONE_NAME: &str = "Europe/Amsterdam";

static AMSTERDAM: LazyLock<TimeZone> = LazyLock::new(|| {
    TimeZone::get(TIMEZONE_NAME).expect("the time zone database is compiled into the binary")
});

pub fn local(instant: Timestamp) -> ZonedDateTime {
    instant.to_zoned_datetime(AMSTERDAM.clone())
}

/// Parses `HH:MM:SS`. Hours may exceed 23 for trips that run past midnight.
pub fn gtfs_seconds(value: &str) -> Option<i64> {
    let mut parts = value.split(':').map(|part| part.trim().parse::<i64>().ok());
    let (hours, minutes, seconds) = (parts.next()??, parts.next()??, parts.next()??);
    parts
        .next()
        .is_none()
        .then_some(hours * 3600 + minutes * 60 + seconds)
}

/// An instant together with the Dutch wall-clock time shown for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalTime {
    pub epoch: i64,
    pub civil: DateTime,
}

impl LocalTime {
    /// The scheduled time `seconds` after the start of `service_date`.
    ///
    /// Counts on the wall clock, as the Python API does. GTFS counts from noon
    /// minus twelve hours, which differs only around clock changes.
    pub fn scheduled(service_date: Date, seconds: i64) -> Option<Self> {
        let civil = service_date
            .at(0, 0, 0, 0)
            .checked_add(SignedDuration::from_secs(seconds))
            .ok()?;
        let instant = AMSTERDAM.to_ambiguous_timestamp(civil).compatible().ok()?;
        Some(Self {
            epoch: instant.as_second(),
            civil,
        })
    }

    pub fn from_epoch(epoch: i64) -> Option<Self> {
        let instant = Timestamp::from_second(epoch).ok()?;
        Some(Self {
            epoch,
            civil: AMSTERDAM.to_datetime(instant),
        })
    }

    /// `HH:MM`
    pub fn clock(&self) -> String {
        format!("{:02}:{:02}", self.civil.hour(), self.civil.minute())
    }

    /// ISO 8601 with the UTC offset, for example `2026-12-22T12:00:00+01:00`.
    pub fn iso(&self) -> String {
        let as_utc = Offset::UTC
            .to_timestamp(self.civil)
            .map_or(self.epoch, |instant| instant.as_second());
        let minutes = (as_utc - self.epoch) / 60;
        let sign = if minutes < 0 { '-' } else { '+' };
        let minutes = minutes.abs();
        format!(
            "{}{sign}{:02}:{:02}",
            self.civil,
            minutes / 60,
            minutes % 60
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::civil::date;

    #[test]
    fn parses_gtfs_times() {
        assert_eq!(gtfs_seconds("08:05:09"), Some(29_109));
        assert_eq!(gtfs_seconds("35:40:00"), Some(128_400));
        assert_eq!(gtfs_seconds(" 8:00:00"), Some(28_800));
        for bad in ["", "08:00", "08:00:00:00", "aa:00:00", "::"] {
            assert_eq!(gtfs_seconds(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn times_past_midnight_fall_on_the_next_day() {
        let time = LocalTime::scheduled(date(2026, 12, 22), 24 * 3600 + 1200).unwrap();
        assert_eq!(time.iso(), "2026-12-23T00:20:00+01:00");
        assert_eq!(time.clock(), "00:20");
    }

    #[test]
    fn clock_changes_match_python() {
        // 02:30 does not exist on 28 March 2027; Python keeps the old offset.
        let gap = LocalTime::scheduled(date(2027, 3, 27), 26 * 3600 + 1800).unwrap();
        assert_eq!(gap.iso(), "2027-03-28T02:30:00+01:00");
        assert_eq!(LocalTime::from_epoch(gap.epoch).unwrap().clock(), "03:30");
        // 02:30 happens twice on 31 October 2027; the first one is used.
        let fold = LocalTime::scheduled(date(2027, 10, 31), 2 * 3600 + 1800).unwrap();
        assert_eq!(fold.iso(), "2027-10-31T02:30:00+02:00");
    }
}
