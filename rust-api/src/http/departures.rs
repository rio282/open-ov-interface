//! The two departure boards: timetable rows with live predictions on top.

use axum::{
    Json,
    extract::{RawQuery, State},
};
use serde::Serialize;

use super::{AppState, error::ApiError, params::Params};
use crate::{
    domain::{
        departures::{self, Departure, ServiceWindow},
        mode_name,
        time::{LocalTime, TIMEZONE_NAME},
    },
    realtime::{DepartureKey, Prediction, Snapshot, Status},
    store::{DepartureDetails, DepartureFilter, Stop},
};

const CONCISE_DEPARTURES: usize = 3;
/// Live data older than this is reported as unavailable to the display.
const REALTIME_FRESH_SECS: i64 = 180;

#[derive(Debug, Serialize)]
struct Live {
    realtime: bool,
    realtime_status: &'static str,
    #[serde(rename = "scheduled_departure_epoch")]
    scheduled_epoch: i64,
    #[serde(rename = "scheduled_departure_time_display")]
    scheduled_display: String,
    #[serde(rename = "expected_departure_epoch")]
    expected_epoch: Option<i64>,
    #[serde(rename = "expected_departure_time_display")]
    expected_display: Option<String>,
    delay_seconds: Option<i64>,
}

impl Live {
    fn new(scheduled: LocalTime, prediction: Option<Prediction>) -> Self {
        let (realtime, realtime_status, expected) = match prediction {
            None => (false, "scheduled_only", None),
            Some(Prediction::Cancelled { has_data }) => (has_data, "cancelled", None),
            Some(Prediction::Skipped) => (true, "skipped", None),
            Some(Prediction::NoData) => (false, "no_data", None),
            Some(Prediction::Unknown) => (true, "no_prediction", None),
            Some(Prediction::ExpectedAt(epoch)) => (true, "updated", Some(epoch)),
            Some(Prediction::Delayed(delay)) => (true, "updated", Some(scheduled.epoch + delay)),
        };
        Self {
            realtime,
            realtime_status,
            scheduled_epoch: scheduled.epoch,
            scheduled_display: scheduled.clock(),
            expected_epoch: expected,
            expected_display: expected
                .and_then(LocalTime::from_epoch)
                .map(|time| time.clock()),
            delay_seconds: expected.map(|epoch| epoch - scheduled.epoch),
        }
    }
}

#[derive(Debug, Serialize)]
struct BoardRow {
    #[serde(flatten)]
    details: DepartureDetails,
    departure_epoch: i64,
    departure_iso: String,
    departure_time_display: String,
    service_date: String,
    #[serde(flatten)]
    live: Live,
    mode: String,
}

impl BoardRow {
    fn new(
        departure: &Departure<'_>,
        details: DepartureDetails,
        feed: &Snapshot,
        now: LocalTime,
    ) -> Self {
        let time = departure.time;
        let key = DepartureKey {
            trip_id: &details.trip_id,
            service_date: departure.service_date,
            stop_sequence: details.stop_sequence,
            stop_id: &details.stop_id,
            scheduled_epoch: time.epoch,
        };
        Self {
            live: Live::new(time, feed.lookup(key, now.epoch)),
            departure_epoch: time.epoch,
            departure_iso: time.iso(),
            departure_time_display: time.clock(),
            service_date: departure.service_date.to_string(),
            mode: mode_name(details.route_type.as_deref()),
            details,
        }
    }
}

struct Board {
    stop: Stop,
    rows: Vec<BoardRow>,
    earlier_available: bool,
}

async fn load_board(
    state: &AppState,
    now: LocalTime,
    stop_id: String,
    filter: DepartureFilter,
    before_epoch: Option<i64>,
    limit: usize,
) -> Result<Board, ApiError> {
    let feed = state.realtime.snapshot();
    let board = state.store.run(move |db| {
        let Some(stop) = db.stop(&stop_id)? else {
            return Ok(None);
        };
        let calls = db.stop_calls(&stop_id, &filter, ServiceWindow::around(now))?;
        let page = match before_epoch {
            Some(before) => departures::earlier(&calls, now, before, limit),
            None => departures::upcoming(&calls, now, limit),
        };
        let rows = page
            .departures
            .iter()
            .map(|d| Ok(BoardRow::new(d, db.departure_details(d.call)?, &feed, now)))
            .collect::<Result<_, crate::store::StoreError>>()?;
        Ok(Some(Board {
            stop,
            rows,
            earlier_available: page.earlier_available,
        }))
    });
    board
        .await?
        .ok_or(ApiError::NotFound("Departure stop not found"))
}

#[derive(Serialize)]
pub struct DeparturesResponse {
    stop: Stop,
    departures: Vec<BoardRow>,
    #[serde(skip_serializing_if = "Option::is_none")]
    count: Option<usize>,
    earlier_available: bool,
    next_before_epoch: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    timezone: Option<&'static str>,
    realtime: Status,
}

pub async fn departures(
    State(state): State<AppState>,
    RawQuery(query): RawQuery,
) -> Result<Json<DeparturesResponse>, ApiError> {
    let mut params = Params::parse(query.as_deref());
    let stop_id = params.required("stop_id");
    let filter = DepartureFilter::new(
        params.optional("route_id"),
        params.optional("destination"),
        params.optional("towards_station"),
        params.optional("towards_stop_id"),
        params.optional("direction_id"),
    );
    let limit = params.integer_in("limit", 1..=100, 12) as usize;
    let before_epoch = params.integer("before_epoch");
    params.finish()?;

    let now = state.now();
    let board = load_board(&state, now, stop_id, filter, before_epoch, limit).await?;
    // Only the first page carries a count and the time zone.
    let first_page = before_epoch.is_none();
    Ok(Json(DeparturesResponse {
        stop: board.stop,
        count: first_page.then_some(board.rows.len()),
        earlier_available: board.earlier_available,
        next_before_epoch: board.rows.first().map(|row| row.departure_epoch),
        departures: board.rows,
        timezone: first_page.then_some(TIMEZONE_NAME),
        realtime: state.realtime.status(now.epoch),
    }))
}

#[derive(Serialize)]
pub struct ConciseResponse {
    stop_id: String,
    direction_id: i64,
    generated_at: i64,
    realtime_available: bool,
    departures: Vec<ConciseRow>,
}

#[derive(Serialize)]
struct ConciseRow {
    destination: String,
    scheduled_epoch: i64,
    expected_epoch: Option<i64>,
    delay_seconds: Option<i64>,
    realtime: bool,
    realtime_status: &'static str,
    cancelled: bool,
}

/// The next three departures in one direction, for the ESP32 display.
pub async fn concise(
    State(state): State<AppState>,
    RawQuery(query): RawQuery,
) -> Result<Json<ConciseResponse>, ApiError> {
    let mut params = Params::parse(query.as_deref());
    let stop_id = params.required("stop_id");
    let direction_id = params.required_integer("direction_id");
    params.finish()?;

    let now = state.now();
    let filter = DepartureFilter::new(None, None, None, None, Some(direction_id.to_string()));
    let board = load_board(&state, now, stop_id, filter, None, CONCISE_DEPARTURES).await?;
    let age = state.realtime.status(now.epoch).last_success_age_seconds;
    Ok(Json(ConciseResponse {
        stop_id: board.stop.stop_id,
        direction_id,
        generated_at: now.epoch,
        realtime_available: age.is_some_and(|age| age < REALTIME_FRESH_SECS),
        departures: board
            .rows
            .into_iter()
            .map(|row| ConciseRow {
                destination: row.details.destination,
                scheduled_epoch: row.live.scheduled_epoch,
                expected_epoch: row.live.expected_epoch,
                delay_seconds: row.live.delay_seconds,
                realtime: row.live.realtime,
                realtime_status: row.live.realtime_status,
                cancelled: row.live.realtime_status == "cancelled",
            })
            .collect(),
    }))
}
