use std::collections::HashMap;

use rusqlite::{OptionalExtension, Row, params_from_iter};
use serde::Serialize;

use super::{Db, StoreError};
use crate::domain::{
    departures::{ActiveDays, ServiceWindow, StopCall},
    mode_name,
    time::gtfs_seconds,
};

/// The headsign, or the name of the last stop when there is none.
/// Expects the aliases `t` (trips) and `final_stop` (stops).
const DESTINATION: &str = "COALESCE(NULLIF(t.trip_headsign,''), final_stop.stop_name, '')";
const JOIN_FINAL_STOP: &str = "LEFT JOIN trip_ends te ON te.trip_id=t.trip_id
     LEFT JOIN stops final_stop ON final_stop.stop_id=te.stop_id";
/// Trips that can be boarded at a stop. `CROSS JOIN` makes SQLite start from
/// the stop; the Python version could end up testing every trip in the country.
const TRIPS_AT_STOP: &str = "FROM stop_times st CROSS JOIN trips t ON t.trip_id=st.trip_id";
const BOARDABLE: &str = "st.stop_id=? AND COALESCE(st.pickup_type,'0') <> '1'";

pub type ServiceCalendar = HashMap<String, ActiveDays>;

#[derive(Debug, Serialize)]
pub struct City {
    pub city: String,
    pub stop_count: i64,
}

#[derive(Debug, Serialize)]
pub struct Stop {
    pub stop_id: String,
    pub stop_name: Option<String>,
    pub city: Option<String>,
    pub platform_code: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct StopMatch {
    #[serde(flatten)]
    pub stop: Stop,
    pub stop_code: Option<String>,
    #[serde(flatten)]
    pub direction: Direction,
}

/// Where most trips from a stop end; tells apart stops that share a name.
#[derive(Debug, Default, Serialize)]
pub struct Direction {
    pub towards_stop_id: Option<String>,
    pub towards_station: Option<String>,
    pub direction_id: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Line {
    pub route_id: String,
    pub route_number: Option<String>,
    pub route_long_name: Option<String>,
    pub route_type: Option<String>,
    pub agency_name: Option<String>,
    pub mode: String,
}

#[derive(Debug, Serialize)]
pub struct Destination {
    pub destination: String,
}

#[derive(Debug, Serialize)]
pub struct DestinationCount {
    pub destination: String,
    pub trip_count: i64,
}

#[derive(Debug, Serialize)]
pub struct DepartureDetails {
    pub departure_time: Option<String>,
    pub arrival_time: Option<String>,
    pub stop_sequence: i64,
    pub stop_id: String,
    pub route_id: String,
    pub route_number: Option<String>,
    pub route_type: Option<String>,
    pub route_long_name: Option<String>,
    pub agency_name: Option<String>,
    pub trip_id: String,
    pub destination: String,
    pub stop_name: Option<String>,
    pub platform_code: Option<String>,
}

#[derive(Debug, Default)]
pub struct DepartureFilter {
    pub route_id: Option<String>,
    pub destination: Option<String>,
    pub towards: Option<Towards>,
}

/// Only the most specific direction filter in a request is used.
#[derive(Debug)]
pub enum Towards {
    DirectionId(String),
    StopId(String),
    StationName(String),
}

impl DepartureFilter {
    /// Empty values count as absent, except for `direction_id`, which then
    /// matches trips without a direction. Both follow the Python API.
    pub fn new(
        route_id: Option<String>,
        destination: Option<String>,
        towards_station: Option<String>,
        towards_stop_id: Option<String>,
        direction_id: Option<String>,
    ) -> Self {
        let filled = |value: Option<String>| value.filter(|v| !v.is_empty());
        Self {
            route_id: filled(route_id),
            destination: filled(destination),
            towards: direction_id
                .map(Towards::DirectionId)
                .or_else(|| filled(towards_stop_id).map(Towards::StopId))
                .or_else(|| filled(towards_station).map(Towards::StationName)),
        }
    }
}

fn line(row: &Row<'_>) -> rusqlite::Result<Line> {
    let route_type: Option<String> = row.get("route_type")?;
    Ok(Line {
        route_id: row.get("route_id")?,
        route_number: row.get("route_short_name")?,
        route_long_name: row.get("route_long_name")?,
        mode: mode_name(route_type.as_deref()),
        route_type,
        agency_name: row.get("agency_name")?,
    })
}

impl Db {
    fn select<T>(
        &self,
        sql: &str,
        params: &[&str],
        map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<Vec<T>, StoreError> {
        let mut statement = self.connection.prepare(sql)?;
        let rows = statement.query_map(params_from_iter(params), map)?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn cities(&self) -> Result<Vec<City>, StoreError> {
        self.select(
            "SELECT city, COUNT(*) FROM stops WHERE city IS NOT NULL AND TRIM(city)<>''
             GROUP BY city ORDER BY city COLLATE NOCASE",
            &[],
            |row| {
                Ok(City {
                    city: row.get(0)?,
                    stop_count: row.get(1)?,
                })
            },
        )
    }

    pub fn stop(&self, stop_id: &str) -> Result<Option<Stop>, StoreError> {
        let sql = "SELECT stop_id, stop_name, city, platform_code FROM stops WHERE stop_id=?";
        let stop = self.connection.query_row(sql, [stop_id], |row| {
            Ok(Stop {
                stop_id: row.get(0)?,
                stop_name: row.get(1)?,
                city: row.get(2)?,
                platform_code: row.get(3)?,
            })
        });
        Ok(stop.optional()?)
    }

    /// Stops whose name, code or ID contains `query`; names starting with it
    /// come first. `limit` is a validated number, so it is safe to inline.
    pub fn search_stops(
        &self,
        query: &str,
        city: Option<&str>,
        limit: i64,
    ) -> Result<Vec<StopMatch>, StoreError> {
        let (contains, prefix) = (format!("%{query}%"), format!("{query}%"));
        let mut sql = "SELECT stop_id, stop_name, city, platform_code, stop_code FROM stops s
             WHERE COALESCE(location_type,'0') IN ('0','')"
            .to_owned();
        let mut params = Vec::new();
        if !query.is_empty() {
            sql += " AND (s.stop_name LIKE ? OR s.stop_code LIKE ? OR s.stop_id LIKE ?)";
            params.extend([contains.as_str(); 3]);
        }
        if let Some(city) = city {
            sql += " AND s.city = ?";
            params.push(city);
        }
        sql += " ORDER BY ";
        if !query.is_empty() {
            sql += "CASE WHEN s.stop_name LIKE ? THEN 0 ELSE 1 END, ";
            params.push(&prefix);
        }
        sql += &format!("s.stop_name COLLATE NOCASE LIMIT {limit}");

        let mut stops = self.select(&sql, &params, |row| {
            Ok(StopMatch {
                stop: Stop {
                    stop_id: row.get(0)?,
                    stop_name: row.get(1)?,
                    city: row.get(2)?,
                    platform_code: row.get(3)?,
                },
                stop_code: row.get(4)?,
                direction: Direction::default(),
            })
        })?;
        self.add_directions(&mut stops)?;
        Ok(stops)
    }

    fn add_directions(&self, stops: &mut [StopMatch]) -> Result<(), StoreError> {
        let mut statement = self.connection.prepare(
            "SELECT ends.stop_id, terminal.stop_name, ends.direction_id
             FROM (SELECT te.stop_id, t.direction_id, COUNT(*) AS trip_count
                   FROM stop_times st CROSS JOIN trips t ON t.trip_id=st.trip_id
                   JOIN trip_ends te ON te.trip_id=st.trip_id
                   WHERE st.stop_id=?
                   GROUP BY te.stop_id, t.direction_id) ends
             JOIN stops terminal ON terminal.stop_id=ends.stop_id
             WHERE TRIM(terminal.stop_name) <> ''
             ORDER BY ends.trip_count DESC, ends.direction_id,
                      terminal.stop_name COLLATE NOCASE, ends.stop_id
             LIMIT 1",
        )?;
        for stop in stops {
            let direction = statement.query_row([&stop.stop.stop_id], |row| {
                Ok(Direction {
                    towards_stop_id: row.get(0)?,
                    towards_station: row.get(1)?,
                    direction_id: row.get(2)?,
                })
            });
            stop.direction = direction.optional()?.unwrap_or_default();
        }
        Ok(())
    }

    pub fn lines(&self, stop_id: &str) -> Result<Vec<Line>, StoreError> {
        let sql = format!(
            "SELECT DISTINCT r.route_id, r.route_short_name, r.route_long_name, r.route_type, r.agency_name
             {TRIPS_AT_STOP} JOIN routes r ON r.route_id=t.route_id
             WHERE {BOARDABLE}
             ORDER BY r.route_short_name COLLATE NOCASE, r.agency_name, r.route_id"
        );
        self.select(&sql, &[stop_id], line)
    }

    pub fn lines_to(&self, stop_id: &str, destination: &str) -> Result<Vec<Line>, StoreError> {
        let sql = format!(
            "SELECT DISTINCT r.route_id, r.route_short_name, r.route_long_name, r.route_type, r.agency_name
             {TRIPS_AT_STOP} JOIN routes r ON r.route_id=t.route_id {JOIN_FINAL_STOP}
             WHERE {BOARDABLE} AND {DESTINATION}=?
             ORDER BY r.route_short_name COLLATE NOCASE, r.agency_name, r.route_id"
        );
        self.select(&sql, &[stop_id, destination], line)
    }

    pub fn destinations(&self, stop_id: &str) -> Result<Vec<Destination>, StoreError> {
        let sql = format!(
            "SELECT DISTINCT {DESTINATION} AS destination {TRIPS_AT_STOP} {JOIN_FINAL_STOP}
             WHERE {BOARDABLE} AND {DESTINATION} <> ''
             ORDER BY destination COLLATE NOCASE, destination"
        );
        self.select(&sql, &[stop_id], |row| {
            Ok(Destination {
                destination: row.get(0)?,
            })
        })
    }

    pub fn route_destinations(
        &self,
        route_id: &str,
        stop_id: &str,
    ) -> Result<Vec<DestinationCount>, StoreError> {
        let sql = format!(
            "SELECT {DESTINATION} AS destination, COUNT(DISTINCT t.trip_id)
             {TRIPS_AT_STOP} {JOIN_FINAL_STOP}
             WHERE {BOARDABLE} AND t.route_id=? AND {DESTINATION} <> ''
             GROUP BY destination ORDER BY destination COLLATE NOCASE, destination"
        );
        self.select(&sql, &[stop_id, route_id], |row| {
            Ok(DestinationCount {
                destination: row.get(0)?,
                trip_count: row.get(1)?,
            })
        })
    }

    /// Every boardable call at a stop that runs at least once in `window`.
    pub fn stop_calls(
        &self,
        stop_id: &str,
        filter: &DepartureFilter,
        window: ServiceWindow,
    ) -> Result<Vec<StopCall>, StoreError> {
        let mut conditions = String::new();
        let mut params = vec![stop_id];
        let mut needs_final_stop = false;
        if let Some(route_id) = &filter.route_id {
            conditions += " AND t.route_id=?";
            params.push(route_id);
        }
        if let Some(destination) = &filter.destination {
            conditions += &format!(" AND {DESTINATION}=?");
            params.push(destination);
            needs_final_stop = true;
        }
        match &filter.towards {
            Some(Towards::DirectionId(id)) => {
                conditions += " AND t.direction_id=?";
                params.push(id);
            }
            Some(Towards::StopId(id)) => {
                conditions += " AND te.stop_id=?";
                params.push(id);
                needs_final_stop = true;
            }
            Some(Towards::StationName(name)) => {
                conditions += " AND final_stop.stop_name=?";
                params.push(name);
                needs_final_stop = true;
            }
            None => {}
        }
        let final_stop = if needs_final_stop {
            JOIN_FINAL_STOP
        } else {
            ""
        };
        let sql = format!(
            "SELECT t.service_id, COALESCE(NULLIF(st.departure_time,''), st.arrival_time),
                    st.trip_id, st.stop_sequence
             {TRIPS_AT_STOP} JOIN routes r ON r.route_id=t.route_id {final_stop}
             WHERE {BOARDABLE} {conditions}"
        );

        let calendar = self.service_calendar(window)?;
        let mut statement = self.connection.prepare(&sql)?;
        let mut rows = statement.query(params_from_iter(params))?;
        let mut calls = Vec::new();
        while let Some(row) = rows.next()? {
            // Most rows do not run this week; check that before copying strings.
            let service_id = row.get_ref(0)?.as_str_or_null().unwrap_or_default();
            let Some(&days) = service_id.and_then(|id| calendar.get(id)) else {
                continue;
            };
            let time = row.get_ref(1)?.as_str_or_null().unwrap_or_default();
            let Some(seconds) = time.and_then(gtfs_seconds) else {
                continue;
            };
            calls.push(StopCall {
                trip_id: row.get(2)?,
                stop_sequence: row.get(3)?,
                seconds,
                days,
            });
        }
        Ok(calls)
    }

    pub fn departure_details(&self, call: &StopCall) -> Result<DepartureDetails, StoreError> {
        let mut statement = self.connection.prepare_cached(&format!(
            "SELECT st.departure_time, st.arrival_time, st.stop_sequence, st.stop_id, r.route_id,
                    r.route_short_name, r.route_type, r.route_long_name, r.agency_name, t.trip_id,
                    {DESTINATION}, s.stop_name, s.platform_code
             FROM stop_times st JOIN trips t ON t.trip_id=st.trip_id
             JOIN routes r ON r.route_id=t.route_id JOIN stops s ON s.stop_id=st.stop_id
             {JOIN_FINAL_STOP}
             WHERE st.trip_id=? AND st.stop_sequence=?"
        ))?;
        Ok(
            statement.query_row((&call.trip_id, call.stop_sequence), |row| {
                Ok(DepartureDetails {
                    departure_time: row.get(0)?,
                    arrival_time: row.get(1)?,
                    stop_sequence: row.get(2)?,
                    stop_id: row.get(3)?,
                    route_id: row.get(4)?,
                    route_number: row.get(5)?,
                    route_type: row.get(6)?,
                    route_long_name: row.get(7)?,
                    agency_name: row.get(8)?,
                    trip_id: row.get(9)?,
                    destination: row.get(10)?,
                    stop_name: row.get(11)?,
                    platform_code: row.get(12)?,
                })
            })?,
        )
    }

    /// Weekly patterns from `calendar`, corrected by `calendar_dates`.
    pub(super) fn load_service_calendar(
        &self,
        window: ServiceWindow,
    ) -> Result<ServiceCalendar, StoreError> {
        let mut calendar = ServiceCalendar::new();
        let mut exceptions = self.connection.prepare(
            "SELECT service_id, CAST(exception_type AS TEXT) FROM calendar_dates
             WHERE date=? AND service_id IS NOT NULL",
        )?;
        for (day, date) in window.dates().enumerate() {
            let ymd = date.strftime("%Y%m%d").to_string();
            let weekday = date.strftime("%A").to_string().to_lowercase();
            let mut weekly = self.connection.prepare(&format!(
                "SELECT service_id FROM calendar WHERE {weekday}='1' AND start_date<=?1 AND end_date>=?1"
            ))?;
            let mut rows = weekly.query([&ymd])?;
            while let Some(row) = rows.next()? {
                calendar.entry(row.get(0)?).or_default().set(day, true);
            }
            let mut rows = exceptions.query([&ymd])?;
            while let Some(row) = rows.next()? {
                let active = match row.get_ref(1)?.as_str_or_null().unwrap_or_default() {
                    Some("1") => true,
                    Some("2") => false,
                    _ => continue,
                };
                calendar.entry(row.get(0)?).or_default().set(day, active);
            }
        }
        calendar.retain(|_, days| !days.is_empty());
        Ok(calendar)
    }
}
