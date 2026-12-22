//! Which departures belong on a board, independent of storage and transport.

use jiff::civil::Date;

use super::time::LocalTime;

/// Service days searched after today for upcoming departures.
pub const DAYS_AHEAD: usize = 7;
/// Yesterday, today and the days ahead. Yesterday matters because GTFS stores
/// a trip at 00:20 as 24:20 on the previous service day.
pub const WINDOW_DAYS: usize = DAYS_AHEAD + 2;

/// The service days a board looks at, starting yesterday.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ServiceWindow {
    today: Date,
}

impl ServiceWindow {
    pub fn around(now: LocalTime) -> Self {
        Self {
            today: now.civil.date(),
        }
    }

    pub fn dates(self) -> impl Iterator<Item = Date> {
        // Only fails at the limits of the calendar (year 9999).
        let first = self.today.yesterday().unwrap_or(self.today);
        first.series(jiff::Span::new().days(1)).take(WINDOW_DAYS)
    }
}

/// Days of a [`ServiceWindow`] on which a service runs; bit 0 is yesterday.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ActiveDays(u16);

impl ActiveDays {
    pub fn set(&mut self, day: usize, active: bool) {
        if active {
            self.0 |= 1 << day;
        } else {
            self.0 &= !(1 << day);
        }
    }

    pub fn contains(self, day: usize) -> bool {
        self.0 & (1 << day) != 0
    }

    pub fn is_empty(self) -> bool {
        self.0 == 0
    }
}

/// A trip calling at the requested stop, on one or more service days.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StopCall {
    pub trip_id: String,
    pub stop_sequence: i64,
    /// Seconds after the start of the service day.
    pub seconds: i64,
    pub days: ActiveDays,
}

/// One departure of a [`StopCall`] on a specific service day.
#[derive(Debug, Clone, Copy)]
pub struct Departure<'a> {
    pub call: &'a StopCall,
    pub service_date: Date,
    pub time: LocalTime,
}

pub struct Page<'a> {
    pub departures: Vec<Departure<'a>>,
    pub earlier_available: bool,
}

fn expand(calls: &[StopCall], window: ServiceWindow) -> Vec<Departure<'_>> {
    let mut departures: Vec<_> = window
        .dates()
        .enumerate()
        .flat_map(|(day, service_date)| {
            calls
                .iter()
                .filter(move |call| call.days.contains(day))
                .filter_map(move |call| {
                    let time = LocalTime::scheduled(service_date, call.seconds)?;
                    Some(Departure {
                        call,
                        service_date,
                        time,
                    })
                })
        })
        .collect();
    departures.sort_by(|a, b| {
        (a.time.epoch, a.service_date, &a.call.trip_id).cmp(&(
            b.time.epoch,
            b.service_date,
            &b.call.trip_id,
        ))
    });
    departures
}

/// Earlier pages go back to the start of today: today's service day plus the
/// part of yesterday's that runs after midnight.
fn belongs_to_today(departure: &Departure<'_>, today: Date) -> bool {
    departure.service_date == today
        || (departure.service_date < today && departure.time.civil.date() >= today)
}

/// The next `limit` departures from `now`.
pub fn upcoming(calls: &[StopCall], now: LocalTime, limit: usize) -> Page<'_> {
    let window = ServiceWindow::around(now);
    let mut departures = expand(calls, window);
    let first_upcoming = departures.partition_point(|d| d.time.epoch < now.epoch);
    let earlier_available = departures[..first_upcoming]
        .iter()
        .any(|d| belongs_to_today(d, window.today));
    departures.drain(..first_upcoming);
    departures.truncate(limit);
    Page {
        departures,
        earlier_available,
    }
}

/// The last `limit` departures of today before `before_epoch`, oldest first.
pub fn earlier(calls: &[StopCall], now: LocalTime, before_epoch: i64, limit: usize) -> Page<'_> {
    let window = ServiceWindow::around(now);
    let end = before_epoch.min(now.epoch);
    let mut departures = expand(calls, window);
    departures.retain(|d| d.time.epoch < end && belongs_to_today(d, window.today));
    // Newest first; the stable sort keeps the order of simultaneous departures.
    departures.sort_by_key(|d| std::cmp::Reverse(d.time.epoch));
    let earlier_available = departures.len() > limit;
    departures.truncate(limit);
    departures.sort_by_key(|d| d.time.epoch);
    Page {
        departures,
        earlier_available,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::civil::date;

    fn call(trip_id: &str, clock: &str, days: &[usize]) -> StopCall {
        let mut active = ActiveDays::default();
        days.iter().for_each(|&day| active.set(day, true));
        StopCall {
            trip_id: trip_id.into(),
            stop_sequence: 1,
            seconds: crate::domain::time::gtfs_seconds(clock).unwrap(),
            days: active,
        }
    }

    fn at(hour: i64, minute: i64) -> LocalTime {
        LocalTime::scheduled(date(2026, 12, 23), hour * 3600 + minute * 60).unwrap()
    }

    fn ids(page: &Page<'_>) -> Vec<String> {
        page.departures
            .iter()
            .map(|d| format!("{}@{}", d.call.trip_id, d.time.clock()))
            .collect()
    }

    #[test]
    fn shows_yesterdays_night_trips_after_midnight() {
        let calls = [
            call("night", "24:20:00", &[0, 1]),
            call("day", "06:00:00", &[1]),
        ];
        let page = upcoming(&calls, at(0, 10), 10);
        assert_eq!(ids(&page), ["night@00:20", "day@06:00", "night@00:20"]);
        assert_eq!(page.departures[0].service_date, date(2026, 12, 22));
        assert!(!page.earlier_available);
    }

    #[test]
    fn a_departure_right_now_is_upcoming() {
        let calls = [call("a", "12:00:00", &[1])];
        assert_eq!(ids(&upcoming(&calls, at(12, 0), 5)), ["a@12:00"]);
        assert!(
            earlier(&calls, at(12, 0), i64::MAX, 5)
                .departures
                .is_empty()
        );
    }

    #[test]
    fn earlier_pages_stop_at_midnight() {
        let calls = [
            call("yesterday", "23:50:00", &[0]),
            call("night", "24:20:00", &[0]),
            call("b", "08:00:00", &[1]),
            call("c", "09:00:00", &[1]),
        ];
        let now = at(12, 0);
        let page = earlier(&calls, now, now.epoch, 2);
        assert_eq!(ids(&page), ["b@08:00", "c@09:00"]);
        assert!(page.earlier_available);
        let page = earlier(&calls, now, page.departures[0].time.epoch, 2);
        assert_eq!(ids(&page), ["night@00:20"]);
        assert!(!page.earlier_available);
    }

    #[test]
    fn active_days_can_be_switched_off_again() {
        let mut days = ActiveDays::default();
        days.set(3, true);
        assert!(days.contains(3) && !days.contains(2));
        days.set(3, false);
        assert!(days.is_empty());
    }
}
