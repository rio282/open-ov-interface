//! Compares the Rust API with responses recorded from the Python original.
//! `tests/contract/record_python.py` creates the recordings.

use std::{fs, path::Path, sync::LazyLock, time::Duration};

use axum::{
    body::Body,
    http::{Request, StatusCode, header},
    response::Response,
};
use http_body_util::BodyExt;
use jiff::Timestamp;
use rust_api::{
    builder::{self, Paths},
    config::{BuildMode, BuilderConfig, QueryConfig, RealtimeConfig},
    http::{AppState, router},
    power::Power,
    realtime::{Realtime, Snapshot},
    store::Store,
};
use serde_json::{Map, Value, json};
use tempfile::TempDir;
use tower::ServiceExt;

const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
const FEED_DATE: &str = "2026-12-22";

static RECORDED: LazyLock<Value> = LazyLock::new(|| fixture("python_responses.json"));

fn fixture(name: &str) -> Value {
    let text = fs::read_to_string(Path::new(FIXTURES).join(name)).unwrap();
    serde_json::from_str(&text).unwrap()
}

fn builder_config(mode: BuildMode) -> BuilderConfig {
    BuilderConfig {
        gtfs_url: "http://127.0.0.1:9/unused".into(),
        user_agent: "test".into(),
        mode,
        batch_size: 7,
        cache_kib: 4096,
        progress_interval: Duration::from_secs(60),
        discard_partial: false,
        keep_unusable: true,
    }
}

fn data_dir() -> (TempDir, Paths) {
    let dir = tempfile::tempdir().unwrap();
    let paths = Paths::in_dir(dir.path());
    fs::copy(Path::new(FIXTURES).join("gtfs.zip"), &paths.archive).unwrap();
    fs::copy(
        Path::new(FIXTURES).join("stop_city_overrides.csv"),
        &paths.city_overrides,
    )
    .unwrap();
    (dir, paths)
}

struct App {
    state: AppState,
    _dir: TempDir,
}

impl App {
    /// A freshly built database, the recorded feed and a clock fixed at `clock`.
    fn at(clock: fn() -> Timestamp) -> Self {
        let (dir, paths) = data_dir();
        builder::build(&paths, &builder_config(BuildMode::Fast)).unwrap();
        let queries = QueryConfig {
            max_concurrent: 2,
            timeout: Duration::from_secs(20),
        };
        let realtime = Realtime::new(RealtimeConfig {
            feed_url: "https://gtfs.ovapi.nl/nl/tripUpdates.pb".into(),
            user_agent: "test".into(),
            poll_interval: Duration::from_secs(60),
        });
        let payload = fs::read(Path::new(FIXTURES).join("feed.pb")).unwrap();
        let snapshot = Snapshot::decode(&payload).unwrap();
        realtime.store(snapshot, payload.len(), clock().as_second() - 42);
        let state = AppState {
            store: Store::open(&paths.database, &queries).unwrap(),
            realtime,
            power: Power::default(),
            web_enabled: false,
            clock,
        };
        Self { state, _dir: dir }
    }

    async fn send(&self, method: &str, target: &str) -> Response {
        let request = Request::builder().method(method).uri(target);
        let request = request.body(Body::empty()).unwrap();
        router(self.state.clone()).oneshot(request).await.unwrap()
    }

    async fn get(&self, target: &str) -> (StatusCode, Value) {
        let response = self.send("GET", target).await;
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
    }
}

/// Applies the approved bug fix D1 to a recorded row: live data for the feed's
/// date no longer shows up on other service days.
fn without_leaked_live_data(row: &mut Map<String, Value>) {
    if row["service_date"] == FEED_DATE {
        return;
    }
    row["realtime"] = json!(false);
    row["realtime_status"] = json!("scheduled_only");
    for field in [
        "expected_departure_epoch",
        "expected_departure_time_display",
        "delay_seconds",
    ] {
        row[field] = Value::Null;
    }
}

fn is_after_midnight_trip(row: &Value, today: &str) -> bool {
    row["service_date"].as_str().unwrap() < today
}

fn concise_row(row: &Value) -> Value {
    json!({
        "destination": row["destination"],
        "scheduled_epoch": row["scheduled_departure_epoch"],
        "expected_epoch": row["expected_departure_epoch"],
        "delay_seconds": row["delay_seconds"],
        "realtime": row["realtime"],
        "realtime_status": row["realtime_status"],
        "cancelled": row["realtime_status"] == "cancelled",
    })
}

/// Replays every request recorded at one moment and lists the differences.
async fn compare(name: &str, clock: fn() -> Timestamp) {
    let recorded = &RECORDED[name];
    assert_eq!(recorded["now"], clock().as_second(), "clock of {name}");
    let app = App::at(clock);
    let today = clock()
        .in_tz("Europe/Amsterdam")
        .unwrap()
        .date()
        .to_string();
    let mut differences = Vec::new();
    for (target, expected) in recorded["requests"].as_object().unwrap() {
        let (status, mut actual) = app.get(target).await;
        let mut body = expected["body"].clone();

        // Concise rows have no service date, so trips of yesterday's service day
        // (D1) cannot be told apart. Derive the expected rows from the full
        // board instead, which is itself compared with Python here.
        if let Some(query) = target.strip_prefix("/api/concise/departures?")
            && name != "noon"
            && status == StatusCode::OK
        {
            // The full board compares the direction as text, so `01` is not 1.
            let query = query.replace("direction_id=01", "direction_id=1");
            let (_, board) = app.get(&format!("/api/departures?{query}&limit=3")).await;
            if let Some(rows) = board["departures"].as_array() {
                body["departures"] = rows.iter().map(concise_row).collect();
            }
        }

        // Counts differ because undated copies of dated updates are gone (D1).
        for status in [&mut body, &mut actual] {
            for pointer in ["", "/realtime"] {
                if let Some(Value::Object(fields)) = status.pointer_mut(pointer) {
                    fields.remove("cached_keys");
                }
            }
        }
        if let Some(rows) = body.get_mut("departures").and_then(Value::as_array_mut)
            && target.starts_with("/api/departures")
        {
            rows.iter_mut()
                .for_each(|row| without_leaked_live_data(row.as_object_mut().unwrap()));
        }
        // Trips of yesterday's service day that run today are new (D1). Remove
        // them, then compare as many rows as both have.
        if let Some(rows) = actual.get_mut("departures").and_then(Value::as_array_mut)
            && target.starts_with("/api/departures")
            && rows.iter().any(|row| is_after_midnight_trip(row, &today))
        {
            rows.retain(|row| !is_after_midnight_trip(row, &today));
            let shared = rows.len();
            let old = body["departures"].as_array_mut().unwrap();
            if target.contains("before_epoch") {
                let extra = old.len().saturating_sub(shared);
                old.drain(..extra);
            } else {
                old.truncate(shared);
            }
            for field in ["count", "next_before_epoch", "earlier_available"] {
                body.as_object_mut().unwrap().remove(field);
                actual.as_object_mut().unwrap().remove(field);
            }
        }
        // Those trips can also be the only earlier departures (D1). Check that
        // they really are the reason before accepting the difference.
        if body["earlier_available"] == json!(false) && actual["earlier_available"] == json!(true) {
            let now = clock().as_second();
            let (_, page) = app.get(&format!("{target}&before_epoch={now}")).await;
            let rows = page["departures"].as_array().unwrap();
            assert!(
                !rows.is_empty() && rows.iter().all(|r| is_after_midnight_trip(r, &today)),
                "{target}"
            );
            body["earlier_available"] = json!(true);
        }
        if status.as_u16() != expected["status"] || body != actual {
            differences.push(format!(
                "{target}\n  python: {} {body}\n  rust:   {status} {actual}",
                expected["status"]
            ));
        }
    }
    assert!(
        differences.is_empty(),
        "{} differences at {name}; first ones:\n{}",
        differences.len(),
        differences
            .iter()
            .take(4)
            .map(|d| d.chars().take(1500).collect::<String>())
            .collect::<Vec<_>>()
            .join("\n")
    );
}

macro_rules! clock {
    ($epoch:literal) => {
        || Timestamp::from_second($epoch).unwrap()
    };
}

const NOON: fn() -> Timestamp = clock!(1_797_937_200);
const AFTER_MIDNIGHT: fn() -> Timestamp = clock!(1_797_981_000);

#[tokio::test]
async fn matches_python_at_noon() {
    compare("noon", NOON).await;
}

#[tokio::test]
async fn matches_python_after_midnight() {
    compare("after_midnight", AFTER_MIDNIGHT).await;
}

#[tokio::test]
async fn matches_python_around_clock_changes() {
    compare("spring", clock!(1_806_193_800)).await;
    compare("spring_eve", clock!(1_806_184_800)).await;
    compare("autumn_eve", clock!(1_824_930_000)).await;
}

#[tokio::test]
async fn builder_matches_python() {
    let expected = fixture("python_db.json");
    for mode in [BuildMode::Fast, BuildMode::Safe] {
        let (_dir, paths) = data_dir();
        builder::build(&paths, &builder_config(mode)).unwrap();
        let connection = rusqlite::Connection::open(&paths.database).unwrap();
        for (table, rows) in expected["tables"].as_object().unwrap() {
            let single = matches!(table.as_str(), "trip_ends" | "stop_city_overrides");
            let order = if single { "1" } else { "1, 2, 3" };
            let mut statement = connection
                .prepare(&format!("SELECT * FROM {table} ORDER BY {order}"))
                .unwrap();
            let columns = statement.column_count();
            let actual: Vec<Value> = statement
                .query_map([], |row| {
                    (0..columns)
                        .map(|i| {
                            Ok(match row.get(i)? {
                                rusqlite::types::Value::Null => Value::Null,
                                rusqlite::types::Value::Integer(n) => json!(n),
                                rusqlite::types::Value::Real(n) => json!(n),
                                rusqlite::types::Value::Text(t) => json!(t),
                                rusqlite::types::Value::Blob(_) => unreachable!(),
                            })
                        })
                        .collect()
                })
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            assert_eq!(&Value::Array(actual), rows, "{table} in {mode:?} mode");
        }
    }
}

#[tokio::test]
async fn night_trips_of_the_previous_service_day_are_shown() {
    let app = App::at(AFTER_MIDNIGHT);
    let (_, body) = app
        .get("/api/concise/departures?stop_id=S1&direction_id=0")
        .await;
    let epochs: Vec<_> = body["departures"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["scheduled_epoch"].as_i64().unwrap())
        .collect();
    let midnight = AFTER_MIDNIGHT().as_second() - 600;
    // 00:20 and 02:30 belong to yesterday; the other 02:30 is today's own trip.
    assert_eq!(epochs, [midnight + 1200, midnight + 9000, midnight + 9000]);
}

#[tokio::test]
async fn http_details() {
    let app = App::at(NOON);
    // The ESP32 display reads the raw stream and cannot handle chunked bodies.
    let response = app
        .send("GET", "/api/concise/departures?stop_id=S1&direction_id=0")
        .await;
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    assert_eq!(
        response.headers()[header::X_CONTENT_TYPE_OPTIONS],
        "nosniff"
    );
    assert!(response.headers().contains_key("x-request-id"));
    assert!(
        response.into_body().size_hint_exact(),
        "body length must be known"
    );

    let response = app.send("POST", "/api/cities").await;
    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(response.headers()[header::ALLOW], "GET,HEAD");

    let response = app.send("GET", "/api/stops/?q=a").await;
    assert_eq!(response.status(), StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(response.headers()[header::LOCATION], "/api/stops?q=a");
}

trait ExactSize {
    fn size_hint_exact(&self) -> bool;
}

impl ExactSize for Body {
    fn size_hint_exact(&self) -> bool {
        axum::body::HttpBody::size_hint(self).exact().is_some()
    }
}

#[tokio::test]
async fn web_page_is_opt_in_and_documented_paths_exist() {
    let mut app = App::at(NOON);
    for path in fixture("python_openapi.json")["paths"]
        .as_object()
        .unwrap()
        .keys()
    {
        let (_, body) = app.get(&path.replace("{route_id}", "R1")).await;
        assert_ne!(body["detail"], "Not Found", "{path}");
    }
    for (path, content_type) in [
        ("/docs", "text/html; charset=utf-8"),
        ("/redoc", "text/html; charset=utf-8"),
        ("/openapi.json", "application/json"),
        ("/assets/main.js", "text/javascript; charset=utf-8"),
        ("/assets/style.css", "text/css; charset=utf-8"),
    ] {
        let response = app.send("GET", path).await;
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            content_type,
            "{path}"
        );
    }
    app.state.web_enabled = true;
    let response = app.send("GET", "/").await;
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/html; charset=utf-8"
    );
}

#[tokio::test]
async fn hostile_input_is_treated_as_data() {
    let app = App::at(NOON);
    for value in [
        "S1'%20OR%20'1'='1",
        "%00",
        "%FF%FE",
        "'%3B%20DROP%20TABLE%20stops%3B--",
    ] {
        let (status, _) = app.get(&format!("/api/departures?stop_id={value}")).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{value}");
        let (status, body) = app
            .get(&format!("/api/options/lines?stop_id={value}"))
            .await;
        assert_eq!(
            (status, &body["count"]),
            (StatusCode::OK, &json!(0)),
            "{value}"
        );
    }
}

#[tokio::test]
async fn missing_database_gives_503_without_details() {
    let app = App::at(NOON);
    fs::remove_file(app._dir.path().join("gtfs_nl.db")).unwrap();
    let (status, body) = app.get("/api/cities").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body,
        json!({"detail": "Timetable database is not available"})
    );
}

#[tokio::test]
async fn slow_queries_are_stopped() {
    let app = App::at(NOON);
    let queries = QueryConfig {
        max_concurrent: 1,
        timeout: Duration::from_millis(100),
    };
    let store = Store::open(&app._dir.path().join("gtfs_nl.db"), &queries).unwrap();
    let blocker = tokio::spawn({
        let store = store.clone();
        async move {
            store
                .run(|_| {
                    std::thread::sleep(Duration::from_millis(600));
                    Ok(())
                })
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let waiting = store.run(|db| db.cities()).await;
    assert!(matches!(waiting, Err(rust_api::store::StoreError::Busy)));
    blocker.await.unwrap().unwrap();
}

#[test]
fn interrupted_build_resumes_and_failures_keep_the_live_database() {
    let (_dir, paths) = data_dir();
    let config = builder_config(BuildMode::Safe);
    // A broken overrides file stops the build after the import phases.
    let good = fs::read(&paths.city_overrides).unwrap();
    fs::write(&paths.database, "live").unwrap();
    fs::write(&paths.city_overrides, "wrong,columns\n1,2\n").unwrap();
    assert!(builder::build(&paths, &config).is_err());
    assert_eq!(fs::read(&paths.database).unwrap(), b"live");
    let partial = paths.database.with_extension("building.db");
    assert!(partial.exists());

    // Changed input means the partial build is set aside, not mixed in.
    fs::write(&paths.city_overrides, good).unwrap();
    builder::build(&paths, &config).unwrap();
    assert!(!partial.exists());
    let names: Vec<_> = fs::read_dir(paths.database.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert!(
        names.iter().any(|name| name.contains("discarded")),
        "{names:?}"
    );

    // An unchanged partial build continues: redo it from a copy of the result.
    fs::rename(&paths.database, &partial).unwrap();
    let connection = rusqlite::Connection::open(&partial).unwrap();
    connection
        .execute("DELETE FROM build_meta WHERE key='done:trip_ends'", [])
        .unwrap();
    connection
        .execute("UPDATE routes SET route_desc='kept'", [])
        .unwrap();
    connection.close().unwrap();
    builder::build(&paths, &config).unwrap();
    let connection = rusqlite::Connection::open(&paths.database).unwrap();
    let kept: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM routes WHERE route_desc='kept'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(kept, 5, "finished phases must not run again");
}

#[tokio::test]
async fn a_rebuilt_database_is_used_without_a_restart() {
    let app = App::at(NOON);
    let target = "/api/departures?stop_id=S1";
    assert_eq!(app.get(target).await.1["count"], 12);
    let live = app._dir.path().join("gtfs_nl.db");
    let rebuilt = app._dir.path().join("rebuilt.db");
    fs::copy(&live, &rebuilt).unwrap();
    let connection = rusqlite::Connection::open(&rebuilt).unwrap();
    connection
        .execute_batch("DELETE FROM calendar; DELETE FROM calendar_dates; VACUUM;")
        .unwrap();
    connection.close().unwrap();
    fs::rename(&rebuilt, &live).unwrap();
    // Also proves that the cached service calendar is dropped.
    assert_eq!(app.get(target).await.1["count"], 0);
}
