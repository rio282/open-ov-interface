//! HTTP routes. Handlers validate input and shape output; the rules live in
//! [`crate::domain`] and the queries in [`crate::store`].

mod departures;
mod error;
mod pages;
mod params;
mod timetable;

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use axum::{
    Json, Router,
    extract::{Request, State},
    http::{HeaderName, HeaderValue, header},
    middleware::{self, Next},
    response::{IntoResponse, Redirect, Response},
    routing::get,
};
use jiff::Timestamp;
use tower_http::{
    request_id::{MakeRequestId, PropagateRequestIdLayer, RequestId, SetRequestIdLayer},
    set_header::SetResponseHeaderLayer,
    trace::{DefaultOnResponse, TraceLayer},
};

use self::error::ApiError;
use crate::{
    domain::time::LocalTime,
    power::{Mode, Power},
    realtime::{Realtime, Status},
    store::Store,
};

const REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");

#[derive(Clone)]
pub struct AppState {
    pub store: Store,
    pub realtime: Realtime,
    pub power: Power,
    pub web_enabled: bool,
    /// Replaceable so tests can fix the time.
    pub clock: fn() -> Timestamp,
}

impl AppState {
    fn now(&self) -> LocalTime {
        LocalTime::from_epoch((self.clock)().as_second())
            .expect("a Timestamp is always a valid local time")
    }
}

pub fn router(state: AppState) -> Router {
    let timetable = Router::new()
        .route("/api/cities", get(timetable::cities))
        .route("/api/stops", get(timetable::stops))
        .route("/api/options/lines", get(timetable::lines))
        .route("/api/options/destinations", get(timetable::destinations))
        .route("/api/options/routes", get(timetable::lines_to))
        .route(
            "/api/route/{route_id}/destinations",
            get(timetable::route_destinations),
        )
        .route("/api/departures", get(departures::departures))
        .route("/api/concise/departures", get(departures::concise))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            refuse_while_hibernating,
        ));
    Router::new()
        .route("/", get(pages::home))
        .route("/assets/main.js", get(pages::main_js))
        .route("/assets/style.css", get(pages::style_css))
        .route("/assets/index.html", get(pages::index_html))
        .route("/docs", get(pages::docs))
        .route("/redoc", get(pages::redoc))
        .route("/openapi.json", get(pages::openapi))
        .route("/api/realtime/status", get(realtime_status))
        .merge(timetable)
        .fallback(not_found)
        .method_not_allowed_fallback(|| async { ApiError::MethodNotAllowed })
        .with_state(state)
        // The last layer added sees the request first.
        .layer(PropagateRequestIdLayer::new(REQUEST_ID))
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(|request: &Request| {
                    let id = request.headers().get(REQUEST_ID);
                    tracing::info_span!(
                        "request",
                        id = id.and_then(|id| id.to_str().ok()),
                        method = %request.method(),
                        path = request.uri().path(),
                    )
                })
                .on_response(DefaultOnResponse::new().level(tracing::Level::INFO))
                // Causes are logged where they occur; hibernating is not an error.
                .on_failure(()),
        )
        .layer(SetRequestIdLayer::new(REQUEST_ID, RequestIds::default()))
        .layer(SetResponseHeaderLayer::overriding(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        ))
}

async fn refuse_while_hibernating(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    match state.power.mode() {
        Mode::Active => next.run(request).await,
        Mode::Hibernating => ApiError::Hibernating.into_response(),
    }
}

async fn realtime_status(State(state): State<AppState>) -> Json<Status> {
    Json(state.realtime.status(state.now().epoch))
}

/// Like FastAPI, sends `/api/cities/` to `/api/cities`.
async fn not_found(request: Request) -> Response {
    let path = request.uri().path();
    match path.strip_suffix('/') {
        Some(trimmed) if trimmed.starts_with("/api/") && !trimmed.ends_with('/') => {
            let query = request.uri().query().map(|q| format!("?{q}"));
            Redirect::temporary(&format!("{trimmed}{}", query.unwrap_or_default())).into_response()
        }
        _ => ApiError::NotFound("Not Found").into_response(),
    }
}

/// Numbers requests from the start time, so IDs differ between runs.
#[derive(Clone)]
struct RequestIds(Arc<AtomicU64>);

impl Default for RequestIds {
    fn default() -> Self {
        let start = Timestamp::now().as_microsecond().unsigned_abs();
        Self(Arc::new(AtomicU64::new(start)))
    }
}

impl MakeRequestId for RequestIds {
    fn make_request_id<B>(&mut self, _: &axum::http::Request<B>) -> Option<RequestId> {
        let id = format!("{:x}", self.0.fetch_add(1, Ordering::Relaxed));
        HeaderValue::from_str(&id).ok().map(RequestId::new)
    }
}
