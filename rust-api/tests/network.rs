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
    builder::{self, Origin, Paths},
    config::{BuildMode, BuilderConfig, QueryConfig, RealtimeConfig},
    power::Power,
    realtime::Realtime,
    refresh,
    store::Store,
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
    let poller = tokio::spawn(realtime.clone().poll(Power::default()));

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
        keep_unusable: true,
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
    let names: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert!(
        !names.iter().any(|name| name == "gtfs-nl.zip.part"),
        "no partial download is left behind: {names:?}"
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
        keep_unusable: true,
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

/// A data folder with a nine-day-old archive and the database built from it.
fn old_timetable() -> (tempfile::TempDir, Paths, Store) {
    let dir = tempfile::tempdir().unwrap();
    let paths = Paths::in_dir(dir.path());
    // Padded, so that it counts as a real archive; the zip data is at the end.
    let mut archive = vec![0; 1_100_000];
    archive.extend(fs::read(Path::new(FIXTURES).join("gtfs.zip")).unwrap());
    fs::write(&paths.archive, archive).unwrap();
    let file = fs::File::options()
        .write(true)
        .open(&paths.archive)
        .unwrap();
    let age = Duration::from_secs(9 * 86_400);
    file.set_modified(std::time::SystemTime::now() - age)
        .unwrap();
    builder::build(&paths, &refresh_config("http://unused.test")).unwrap();
    let queries = QueryConfig {
        max_concurrent: 4,
        timeout: Duration::from_secs(20),
    };
    let store = Store::open(&paths.database, &queries).unwrap();
    (dir, paths, store)
}

fn refresh_config(url: &str) -> BuilderConfig {
    BuilderConfig {
        gtfs_url: url.into(),
        user_agent: "test".into(),
        mode: BuildMode::Safe,
        batch_size: 1000,
        cache_kib: 4096,
        progress_interval: Duration::from_secs(60),
        discard_partial: false,
        keep_unusable: false,
    }
}

/// Serves an archive that is newer than any copy older than a day.
async fn serve_archive(archive: Vec<u8>) -> (String, Arc<AtomicUsize>) {
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = requests.clone();
    let handler = move |headers: HeaderMap| async move {
        counter.fetch_add(1, Ordering::SeqCst);
        let since = headers
            .get(header::IF_MODIFIED_SINCE)
            .map(|value| jiff::fmt::rfc2822::parse(value.to_str().unwrap()).unwrap());
        let yesterday = Timestamp::now().as_second() - 86_400;
        if since.is_some_and(|since| since.timestamp().as_second() > yesterday) {
            StatusCode::NOT_MODIFIED.into_response()
        } else {
            archive.into_response()
        }
    };
    (
        serve(Router::new().route("/", get(handler))).await,
        requests,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_installs_a_newer_timetable_while_queries_run() {
    let (_dir, paths, store) = old_timetable();
    let mut archive = vec![1; 1_100_000];
    archive.extend(fs::read(Path::new(FIXTURES).join("gtfs.zip")).unwrap());
    let (url, _) = serve_archive(archive).await;
    // Left over from a build that cannot be resumed.
    let partial = paths.database.with_extension("building.db");
    fs::write(&partial, "damaged").unwrap();

    let clients: Vec<_> = (0..8)
        .map(|_| {
            let store = store.clone();
            tokio::spawn(async move {
                loop {
                    store.run(|db| db.cities()).await.unwrap();
                }
            })
        })
        .collect();
    let config = refresh_config(&url);
    assert!(refresh::refresh(&store, &paths, &config).await.unwrap());
    assert_eq!(builder::origin(&paths).unwrap(), Origin::Current);
    assert!(!refresh::refresh(&store, &paths, &config).await.unwrap());
    for client in clients {
        assert!(!client.is_finished(), "a query failed during the refresh");
        client.abort();
    }
    let mut names: Vec<_> = fs::read_dir(paths.database.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(
        names,
        ["gtfs-nl.zip", "gtfs_nl.db", "gtfs_nl.db.build.lock"]
    );
}

#[tokio::test]
async fn a_failed_refresh_keeps_the_current_timetable() {
    let (_dir, paths, store) = old_timetable();
    let before = fs::read(&paths.database).unwrap();
    let empty_zip = [b"PK\x05\x06".as_slice(), &[0; 18]].concat();
    for archive in [b"not a zip".to_vec(), empty_zip] {
        let (url, _) = serve_archive(archive).await;
        let result = refresh::refresh(&store, &paths, &refresh_config(&url)).await;
        assert!(result.is_err());
        assert!(fs::read(&paths.database).unwrap() == before);
        store.run(|db| db.cities()).await.unwrap();
    }
}

#[tokio::test]
async fn a_missed_refresh_is_caught_up_at_start() {
    let (_dir, paths, store) = old_timetable();
    let mut archive = vec![1; 1_100_000];
    archive.extend(fs::read(Path::new(FIXTURES).join("gtfs.zip")).unwrap());
    let (url, _) = serve_archive(archive).await;
    let before = fs::metadata(&paths.database).unwrap().modified().unwrap();
    let schedule = "04:00".parse().unwrap();
    let task = tokio::spawn(refresh::run(
        store,
        paths.clone(),
        refresh_config(&url),
        schedule,
        Power::default(),
    ));
    for _ in 0..500 {
        let replaced = fs::metadata(&paths.database)
            .and_then(|metadata| metadata.modified())
            .is_ok_and(|modified| modified != before);
        if replaced && builder::origin(&paths).unwrap() == Origin::Current {
            task.abort();
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the timetable was not refreshed");
}

#[tokio::test]
async fn a_database_made_by_python_is_never_touched() {
    let (_dir, paths, store) = old_timetable();
    // Python leaves no build information in the finished database.
    rusqlite::Connection::open(&paths.database)
        .unwrap()
        .execute_batch("DROP TABLE build_meta")
        .unwrap();
    let files = || {
        (
            fs::read(&paths.database).unwrap(),
            fs::read(&paths.archive).unwrap(),
        )
    };
    let before = files();
    let (url, requests) = serve_archive(b"unused".to_vec()).await;
    let config = refresh_config(&url);
    assert!(refresh::refresh(&store, &paths, &config).await.is_err());
    // Returns instead of waiting for the next night.
    let schedule = "04:00".parse().unwrap();
    let run = refresh::run(store, paths.clone(), config, schedule, Power::default());
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .unwrap();
    assert!(files() == before);
    assert_eq!(requests.load(Ordering::SeqCst), 0);
}
