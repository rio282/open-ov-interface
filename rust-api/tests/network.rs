//! The live feed poller and the archive download, against a local server.

use std::{
    fs,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Router,
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
    routing::get,
};
use jiff::Timestamp;
use rust_api::{
    builder,
    config::{BuildMode, BuilderConfig, RealtimeConfig},
    realtime::Realtime,
};
use serde_json::{Value, json};

const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");

async fn serve(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await });
    format!("http://{address}")
}

fn status(realtime: &Realtime) -> Value {
    serde_json::to_value(realtime.status(Timestamp::now().as_second())).unwrap()
}

async fn wait_until(realtime: &Realtime, field: &str, at_least: u64) -> Value {
    for _ in 0..200 {
        let status = status(realtime);
        if status[field].as_u64() >= Some(at_least) {
            return status;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{field} did not reach {at_least}: {}", status(realtime));
}

#[tokio::test]
async fn poller_revalidates_and_survives_failures() {
    let requests = Arc::new(AtomicUsize::new(0));
    let handler = move |headers: HeaderMap| async move {
        // First the feed, then "not modified", then errors.
        match requests.fetch_add(1, Ordering::SeqCst) {
            0 => {
                let feed = fs::read(Path::new(FIXTURES).join("feed.pb")).unwrap();
                ([(header::ETAG, "\"v1\"")], feed).into_response()
            }
            1 if headers
                .get(header::IF_NONE_MATCH)
                .is_some_and(|tag| tag == "\"v1\"") =>
            {
                StatusCode::NOT_MODIFIED.into_response()
            }
            _ => (
                StatusCode::TOO_MANY_REQUESTS,
                [(header::RETRY_AFTER, "600")],
            )
                .into_response(),
        }
    };
    let url = serve(Router::new().route("/feed", get(handler))).await;
    let realtime = Realtime::new(RealtimeConfig {
        feed_url: format!("{url}/feed"),
        user_agent: "test".into(),
        poll_interval: Duration::from_millis(50),
    });
    let poller = tokio::spawn(realtime.clone().poll());

    let after = wait_until(&realtime, "failed_count", 1).await;
    assert_eq!(after["refresh_count"], 2);
    assert_eq!(after["unchanged_count"], 1);
    assert_eq!(after["last_status_code"], 429);
    assert_eq!(
        after["last_error"],
        "feed returned HTTP 429 Too Many Requests"
    );
    assert_eq!(after["trip_updates"], 9, "the last good feed stays in use");

    // Retry-After asked for ten minutes, so no further request may follow.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(status(&realtime)["failed_count"], json!(1));
    poller.abort();
}

#[tokio::test]
async fn a_bad_download_never_replaces_the_archive() {
    let zip = fs::read(Path::new(FIXTURES).join("gtfs.zip")).unwrap();
    let expected = zip.clone();
    let url = serve(
        Router::new()
            .route("/good", get(|| async { zip }))
            .route("/bad", get(|| async { "<html>maintenance</html>" })),
    )
    .await;
    let config = |path: &str| BuilderConfig {
        gtfs_url: format!("{url}/{path}"),
        user_agent: "test".into(),
        mode: BuildMode::Fast,
        batch_size: 1000,
        cache_kib: 4096,
        progress_interval: Duration::from_secs(60),
        discard_partial: false,
    };
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("new").join("gtfs-nl.zip");

    builder::download(&target, &config("good"), false)
        .await
        .unwrap();
    assert_eq!(fs::read(&target).unwrap(), expected);
    for path in ["bad", "missing"] {
        assert!(
            builder::download(&target, &config(path), true)
                .await
                .is_err(),
            "{path}"
        );
        assert_eq!(fs::read(&target).unwrap(), expected, "{path}");
    }
    assert_eq!(
        fs::read_dir(target.parent().unwrap()).unwrap().count(),
        1,
        "no leftovers"
    );
}

#[tokio::test]
async fn an_existing_archive_is_replaced_only_by_a_newer_one() {
    // Large enough to count as a real archive; the zip data is at the end.
    let archive = |marker: u8| {
        let mut bytes = vec![marker; 1_100_000];
        bytes.extend(fs::read(Path::new(FIXTURES).join("gtfs.zip")).unwrap());
        bytes
    };
    let (old, new) = (archive(1), archive(2));
    let published: Timestamp = "2026-12-22T18:00:00Z".parse().unwrap();
    let body = new.clone();
    let handler = move |headers: HeaderMap| async move {
        let since = headers.get(header::IF_MODIFIED_SINCE).map(|value| {
            let text = value.to_str().unwrap();
            assert!(text.ends_with(" GMT"), "HTTP dates must be in GMT: {text}");
            jiff::fmt::rfc2822::parse(text).unwrap().timestamp()
        });
        if since.is_some_and(|since| since >= published) {
            StatusCode::NOT_MODIFIED.into_response()
        } else {
            body.into_response()
        }
    };
    let url = serve(Router::new().route("/zip", get(handler))).await;
    let config = |path: &str| BuilderConfig {
        gtfs_url: format!("{url}/{path}"),
        user_agent: "test".into(),
        mode: BuildMode::Fast,
        batch_size: 1000,
        cache_kib: 4096,
        progress_interval: Duration::from_secs(60),
        discard_partial: false,
    };
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("gtfs-nl.zip");
    for (downloaded, path, expected) in [
        ("2026-12-22T19:00:00Z", "zip", &old),
        ("2026-12-13T23:00:00Z", "offline", &old),
        ("2026-12-13T23:00:00Z", "zip", &new),
    ] {
        fs::write(&target, &old).unwrap();
        let time: Timestamp = downloaded.parse().unwrap();
        let time = std::time::UNIX_EPOCH + Duration::from_secs(time.as_second().unsigned_abs());
        fs::File::options()
            .write(true)
            .open(&target)
            .unwrap()
            .set_modified(time)
            .unwrap();
        builder::download(&target, &config(path), false)
            .await
            .unwrap();
        assert!(
            fs::read(&target).unwrap() == *expected,
            "{downloaded} {path}"
        );
    }
}
