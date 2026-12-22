//! Decoding of GTFS-Realtime TripUpdates.

use std::collections::HashMap;

use jiff::civil::Date;
use prost::Message;

/// The subset of `gtfs-realtime.proto` this service reads.
mod proto {
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct FeedMessage {
        #[prost(message, repeated, tag = "2")]
        pub entity: Vec<FeedEntity>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct FeedEntity {
        #[prost(message, optional, tag = "3")]
        pub trip_update: Option<TripUpdate>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct TripUpdate {
        #[prost(message, optional, tag = "1")]
        pub trip: Option<TripDescriptor>,
        #[prost(message, repeated, tag = "2")]
        pub stop_time_update: Vec<StopTimeUpdate>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct TripDescriptor {
        #[prost(string, optional, tag = "1")]
        pub trip_id: Option<String>,
        #[prost(string, optional, tag = "3")]
        pub start_date: Option<String>,
        #[prost(int32, optional, tag = "4")]
        pub schedule_relationship: Option<i32>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct StopTimeUpdate {
        #[prost(uint32, optional, tag = "1")]
        pub stop_sequence: Option<u32>,
        #[prost(message, optional, tag = "2")]
        pub arrival: Option<StopTimeEvent>,
        #[prost(message, optional, tag = "3")]
        pub departure: Option<StopTimeEvent>,
        #[prost(string, optional, tag = "4")]
        pub stop_id: Option<String>,
        #[prost(int32, optional, tag = "5")]
        pub schedule_relationship: Option<i32>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct StopTimeEvent {
        #[prost(int32, optional, tag = "1")]
        pub delay: Option<i32>,
        #[prost(int64, optional, tag = "2")]
        pub time: Option<i64>,
    }
}

const TRIP_CANCELED: i32 = 3;
const STOP_SKIPPED: i32 = 1;
const STOP_NO_DATA: i32 = 2;

/// An undated update applies to departures at most this far from now.
const UNDATED_RANGE_SECS: u64 = 12 * 3600;

/// What the live feed says about one departure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Prediction {
    /// Cancelled; `has_data` is false if the stop itself is marked "no data".
    Cancelled {
        has_data: bool,
    },
    Skipped,
    NoData,
    /// Expected departure, as an absolute time or relative to the timetable.
    ExpectedAt(i64),
    Delayed(i64),
    /// The trip is in the feed, but without a prediction for this stop.
    Unknown,
}

#[derive(Debug)]
struct StopUpdate {
    stop_sequence: Option<i64>,
    stop_id: Option<String>,
    prediction: Prediction,
    /// The delay that applies to later stops the feed does not list.
    onward_delay: Option<i64>,
}

#[derive(Debug)]
struct TripUpdate {
    start_date: Option<Date>,
    cancelled: bool,
    stops: Vec<StopUpdate>,
}

/// One decoded feed. Never modified; a refresh replaces it.
#[derive(Debug, Default)]
pub struct Snapshot {
    trips: HashMap<String, Vec<TripUpdate>>,
    pub trip_updates: usize,
    pub cached_keys: usize,
}

/// Identifies a scheduled departure in the feed.
#[derive(Debug, Clone, Copy)]
pub struct DepartureKey<'a> {
    pub trip_id: &'a str,
    pub service_date: Date,
    pub stop_sequence: i64,
    pub stop_id: &'a str,
    pub scheduled_epoch: i64,
}

impl Snapshot {
    pub fn decode(payload: &[u8]) -> Result<Self, prost::DecodeError> {
        let mut snapshot = Self::default();
        for entity in proto::FeedMessage::decode(payload)?.entity {
            let Some(update) = entity.trip_update else {
                continue;
            };
            let trip = update.trip.unwrap_or_default();
            let Some(trip_id) = trip.trip_id.filter(|id| !id.is_empty()) else {
                continue;
            };
            snapshot.trip_updates += 1;
            let start_date = match trip.start_date.as_deref().map(str::trim) {
                None | Some("") => None,
                Some(text) => match parse_date(text) {
                    Some(date) => Some(date),
                    // An unreadable date can never match a service day.
                    None => continue,
                },
            };
            let cancelled = trip.schedule_relationship == Some(TRIP_CANCELED);
            let stops = stop_updates(update.stop_time_update, cancelled);
            snapshot.cached_keys += 1 + stops
                .iter()
                .map(|s| usize::from(s.stop_sequence.is_some()) + usize::from(s.stop_id.is_some()))
                .sum::<usize>();
            snapshot.trips.entry(trip_id).or_default().push(TripUpdate {
                start_date,
                cancelled,
                stops,
            });
        }
        Ok(snapshot)
    }

    /// Prefers dated over undated updates, then the stop's position in the trip
    /// over its ID, then the delay at the last listed stop before it, then the
    /// trip as a whole. Later entries override earlier ones.
    pub fn lookup(&self, key: DepartureKey<'_>, now: i64) -> Option<Prediction> {
        let updates = self.trips.get(key.trip_id)?;
        let near = key.scheduled_epoch.abs_diff(now) <= UNDATED_RANGE_SECS;
        let dated = || {
            let wanted = Some(key.service_date);
            updates.iter().rev().filter(move |u| u.start_date == wanted)
        };
        let undated = || {
            updates
                .iter()
                .rev()
                .filter(move |u| near && u.start_date.is_none())
        };

        find_stop(dated(), key)
            .or_else(|| find_stop(undated(), key))
            .or_else(|| {
                dated().chain(undated()).next().map(|trip| {
                    if trip.cancelled {
                        Prediction::Cancelled { has_data: true }
                    } else {
                        propagated_delay(trip, key.stop_sequence)
                            .map_or(Prediction::Unknown, Prediction::Delayed)
                    }
                })
            })
    }
}

fn find_stop<'a>(
    updates: impl Iterator<Item = &'a TripUpdate> + Clone,
    key: DepartureKey<'_>,
) -> Option<Prediction> {
    let stops = updates.flat_map(|update| update.stops.iter().rev());
    stops
        .clone()
        .find(|stop| stop.stop_sequence == Some(key.stop_sequence))
        .or_else(|| {
            stops
                .clone()
                // A trip can call at a stop twice, so the ID counts only when the
                // feed does not say which call it means.
                .find(|stop| {
                    stop.stop_sequence.is_none() && stop.stop_id.as_deref() == Some(key.stop_id)
                })
        })
        .map(|stop| stop.prediction)
}

/// OVapi lists only the stops around a vehicle's position. GTFS-Realtime defines
/// that the last known delay then applies to the rest of the trip.
fn propagated_delay(trip: &TripUpdate, stop_sequence: i64) -> Option<i64> {
    trip.stops
        .iter()
        .rev()
        .find(|stop| {
            stop.stop_sequence
                .is_some_and(|listed| listed < stop_sequence)
        })?
        .onward_delay
}

/// Accepts `YYYYMMDD`, as GTFS prescribes, and `YYYY-MM-DD`.
fn parse_date(text: &str) -> Option<Date> {
    Date::strptime("%Y%m%d", text)
        .or_else(|_| Date::strptime("%Y-%m-%d", text))
        .ok()
}

/// A delay carries over to later stops until a stop reports its own data or
/// "no data". Skipped stops do not interrupt it.
fn stop_updates(mut updates: Vec<proto::StopTimeUpdate>, cancelled: bool) -> Vec<StopUpdate> {
    updates.sort_by_key(|update| update.stop_sequence.map_or(1 << 31, u64::from));
    let mut carried_delay = None;
    updates
        .into_iter()
        .map(|update| {
            let relationship = update.schedule_relationship.unwrap_or_default();
            let no_data = relationship == STOP_NO_DATA;
            let skipped = relationship == STOP_SKIPPED;
            let has_value =
                |event: &proto::StopTimeEvent| event.time.or(event.delay.map(i64::from)).is_some();
            let event = update
                .departure
                .filter(has_value)
                .or(update.arrival.filter(has_value));
            if no_data {
                carried_delay = None;
            } else if let Some(event) = event.as_ref().filter(|_| !skipped) {
                carried_delay = event.delay.map(i64::from);
            }
            let prediction = if cancelled {
                Prediction::Cancelled { has_data: !no_data }
            } else if skipped {
                Prediction::Skipped
            } else if no_data {
                Prediction::NoData
            } else if let Some(time) = event.and_then(|event| event.time) {
                Prediction::ExpectedAt(time)
            } else {
                carried_delay.map_or(Prediction::Unknown, Prediction::Delayed)
            };
            StopUpdate {
                stop_sequence: update.stop_sequence.map(i64::from),
                stop_id: update.stop_id.filter(|id| !id.is_empty()),
                prediction,
                onward_delay: carried_delay,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::civil::date;

    fn feed(start_date: Option<&str>, relationship: Option<i32>, delay: Option<i32>) -> Snapshot {
        let message = proto::FeedMessage {
            entity: vec![proto::FeedEntity {
                trip_update: Some(proto::TripUpdate {
                    trip: Some(proto::TripDescriptor {
                        trip_id: Some("t".into()),
                        start_date: start_date.map(Into::into),
                        schedule_relationship: relationship,
                    }),
                    stop_time_update: vec![proto::StopTimeUpdate {
                        stop_sequence: Some(3),
                        departure: Some(proto::StopTimeEvent { delay, time: None }),
                        ..Default::default()
                    }],
                }),
            }],
        };
        Snapshot::decode(&message.encode_to_vec()).unwrap()
    }

    fn key(day: i8, scheduled_epoch: i64) -> DepartureKey<'static> {
        DepartureKey {
            trip_id: "t",
            service_date: date(2026, 12, day),
            stop_sequence: 3,
            stop_id: "S",
            scheduled_epoch,
        }
    }

    #[test]
    fn dated_updates_stay_on_their_own_day() {
        let delayed = feed(Some("20261222"), None, Some(120));
        assert_eq!(
            delayed.lookup(key(22, 0), 0),
            Some(Prediction::Delayed(120))
        );
        assert_eq!(delayed.lookup(key(23, 0), 0), None);
        let cancelled = feed(Some("2026-12-22"), Some(TRIP_CANCELED), Some(1));
        assert_eq!(
            cancelled.lookup(key(22, 0), 0),
            Some(Prediction::Cancelled { has_data: true })
        );
        assert_eq!(cancelled.lookup(key(23, 0), 0), None);
    }

    #[test]
    fn undated_updates_apply_only_near_now() {
        let snapshot = feed(None, None, Some(60));
        assert_eq!(
            snapshot.lookup(key(22, 3600), 0),
            Some(Prediction::Delayed(60))
        );
        assert_eq!(snapshot.lookup(key(23, 86_400 + 3600), 0), None);
    }

    #[test]
    fn delays_carry_on_to_stops_the_feed_leaves_out() {
        let stop = |sequence, relationship, delay: Option<i32>| proto::StopTimeUpdate {
            stop_sequence: Some(sequence),
            stop_id: Some("S".into()),
            schedule_relationship: relationship,
            departure: delay.map(|delay| proto::StopTimeEvent {
                delay: Some(delay),
                time: None,
            }),
            ..Default::default()
        };
        let updates = vec![
            stop(2, None, Some(60)),
            stop(5, Some(STOP_SKIPPED), Some(0)),
            stop(8, Some(STOP_NO_DATA), Some(0)),
            stop(11, None, Some(-30)),
        ];
        let trip = TripUpdate {
            start_date: Some(date(2026, 12, 22)),
            cancelled: false,
            stops: stop_updates(updates, false),
        };
        let mut snapshot = Snapshot::default();
        snapshot.trips.insert("t".into(), vec![trip]);
        for (stop_sequence, expected) in [
            (1, Prediction::Unknown),
            (2, Prediction::Delayed(60)),
            (3, Prediction::Delayed(60)),
            (5, Prediction::Skipped),
            (6, Prediction::Delayed(60)),
            (8, Prediction::NoData),
            (9, Prediction::Unknown),
            (40, Prediction::Delayed(-30)),
        ] {
            let key = DepartureKey {
                stop_sequence,
                ..key(22, 0)
            };
            assert_eq!(
                snapshot.lookup(key, 0),
                Some(expected),
                "stop {stop_sequence}"
            );
        }
    }

    #[test]
    fn unreadable_input_is_harmless() {
        assert_eq!(
            feed(Some("soon"), None, Some(60)).lookup(key(22, 0), 0),
            None
        );
        assert!(Snapshot::decode(b"<html>not a feed</html>").is_err());
    }
}
