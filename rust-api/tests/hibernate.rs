//! Hibernating and waking on NATS messages, against a minimal NATS server.

use std::{
    collections::HashMap,
    fs,
    net::SocketAddr,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{Router, body::Body, http::Request, http::StatusCode, routing::get};
use http_body_util::BodyExt;
use jiff::Timestamp;
use rust_api::{
    builder::{self, Paths},
    config::{BuildMode, BuilderConfig, QueryConfig, RealtimeConfig},
    http::{AppState, router},
    nats,
    power::{Mode, Power},
    realtime::Realtime,
    store::Store,
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    task::JoinHandle,
};
use tower::ServiceExt;

const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
const POLL_INTERVAL: Duration = Duration::from_millis(400);

/// Speaks just enough of the NATS protocol for one subscriber.
struct NatsServer {
    address: SocketAddr,
    deliver: mpsc::UnboundedSender<&'static str>,
    answers: mpsc::UnboundedReceiver<String>,
    task: JoinHandle<()>,
}

impl NatsServer {
    async fn start(address: SocketAddr) -> Self {
        let listener = TcpListener::bind(address).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (deliver, mut messages) = mpsc::unbounded_channel();
        let (answer, answers) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                serve_client(stream, &mut messages, &answer).await;
            }
        });
        Self {
            address,
            deliver,
            answers,
            task,
        }
    }

    /// Sends a request and returns the answer, once the client subscribed.
    async fn request(&mut self, subject: &'static str) -> String {
        self.deliver.send(subject).unwrap();
        let answer = self.answers.recv();
        let answer = tokio::time::timeout(Duration::from_secs(20), answer).await;
        answer.expect("no answer to the request").unwrap()
    }
}

async fn serve_client(
    stream: TcpStream,
    messages: &mut mpsc::UnboundedReceiver<&'static str>,
    answers: &mpsc::UnboundedSender<String>,
) {
    let (read, mut write) = stream.into_split();
    let mut read = BufReader::new(read);
    let info = r#"{"server_id":"test","server_name":"test","version":"2.15.4","proto":1,"host":"127.0.0.1","port":4222,"headers":true,"max_payload":1048576}"#;
    write
        .write_all(format!("INFO {info}\r\n").as_bytes())
        .await
        .unwrap();
    let mut subscriptions = HashMap::new();
    let mut line = String::new();
    loop {
        tokio::select! {
            read_line = read.read_line(&mut line) => {
                if read_line.unwrap_or(0) == 0 {
                    return;
                }
                let words: Vec<_> = line.split_whitespace().collect();
                match words[0] {
                    "PING" => write.write_all(b"PONG\r\n").await.unwrap(),
                    "SUB" => {
                        subscriptions.insert(words[1].to_owned(), words[2].to_owned());
                    }
                    "PUB" => {
                        assert_eq!(words[1], "inbox");
                        let mut payload = vec![0; words[2].parse::<usize>().unwrap() + 2];
                        read.read_exact(&mut payload).await.unwrap();
                        answers.send(String::from_utf8(payload).unwrap().trim().into()).unwrap();
                    }
                    _ => {}
                }
                line.clear();
            }
            Some(subject) = messages.recv(), if subscriptions.len() == 2 => {
                if subject == "disconnect" {
                    return;
                }
                let id = &subscriptions[subject];
                let message = format!("MSG {subject} {id} inbox 0\r\n\r\n");
                write.write_all(message.as_bytes()).await.unwrap();
            }
        }
    }
}

struct Server {
    state: AppState,
    fetches: Arc<AtomicUsize>,
    _dir: tempfile::TempDir,
}

impl Server {
    async fn start(power: Power) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::in_dir(dir.path());
        fs::copy(Path::new(FIXTURES).join("gtfs.zip"), &paths.archive).unwrap();
        let settings = BuilderConfig {
            gtfs_url: "http://unused.test".into(),
            user_agent: "test".into(),
            mode: BuildMode::Fast,
            batch_size: 1000,
            cache_kib: 4096,
            progress_interval: Duration::from_secs(60),
            discard_partial: false,
            keep_unusable: true,
        };
        builder::build(&paths, &settings).unwrap();
        let queries = QueryConfig {
            max_concurrent: 2,
            timeout: Duration::from_secs(20),
        };

        let fetches = Arc::new(AtomicUsize::new(0));
        let counter = fetches.clone();
        let feed = move || async move {
            counter.fetch_add(1, Ordering::SeqCst);
            fs::read(Path::new(FIXTURES).join("feed.pb")).unwrap()
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let feed_url = format!("http://{}", listener.local_addr().unwrap());
        let feed = Router::new().route("/", get(feed));
        tokio::spawn(async move { axum::serve(listener, feed).await });

        let state = AppState {
            store: Store::open(&paths.database, &queries).unwrap(),
            realtime: Realtime::new(RealtimeConfig {
                feed_url,
                user_agent: "test".into(),
                poll_interval: POLL_INTERVAL,
            }),
            power: power.clone(),
            web_enabled: true,
            clock: Timestamp::now,
        };
        tokio::spawn(state.realtime.clone().poll(power));
        Self {
            state,
            fetches,
            _dir: dir,
        }
    }

    async fn get(&self, target: &str) -> (StatusCode, Value) {
        let request = Request::get(target).body(Body::empty()).unwrap();
        let response = router(self.state.clone()).oneshot(request).await.unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
    }

    /// Waits until the feed is loaded (9 trips) or released (0).
    async fn wait_for_trips(&self, trips: u64) -> Value {
        for _ in 0..500 {
            let (_, status) = self.get("/api/realtime/status").await;
            if status["trip_updates"] == trips {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("never had {trips} trips");
    }
}

#[tokio::test]
async fn hibernate_releases_and_wake_restores() {
    let power = Power::default();
    let server = Server::start(power.clone()).await;
    let mut nats = NatsServer::start("127.0.0.1:0".parse().unwrap()).await;
    let address = nats.address.to_string().parse().unwrap();
    tokio::spawn(nats::listen(address, power.clone()));
    let status = server.wait_for_trips(9).await;
    assert_eq!(status["enabled"], true);

    assert_eq!(nats.request("hibernate").await, "hibernating");
    assert_eq!(nats.request("hibernate").await, "hibernating");
    let status = server.wait_for_trips(0).await;
    assert_eq!(status["enabled"], false);
    assert_eq!(status["cached_keys"], 0);
    for path in [
        "/api/departures",
        "/api/concise/departures",
        "/api/stops?q=a",
        "/api/cities",
    ] {
        let (code, body) = server.get(path).await;
        assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert_eq!(body, json!({"detail": "Server is hibernating"}), "{path}");
    }
    assert_eq!(server.get("/").await.0, StatusCode::OK);
    let fetches = server.fetches.load(Ordering::SeqCst);
    tokio::time::sleep(POLL_INTERVAL * 2).await;
    assert_eq!(
        server.fetches.load(Ordering::SeqCst),
        fetches,
        "kept polling"
    );

    assert_eq!(nats.request("wake").await, "active");
    let status = server.wait_for_trips(9).await;
    assert_eq!(status["enabled"], true);
    assert_eq!(server.get("/api/cities").await.0, StatusCode::OK);
}

#[tokio::test]
async fn waking_often_does_not_fetch_more_often() {
    let power = Power::default();
    let server = Server::start(power.clone()).await;
    server.wait_for_trips(9).await;
    let started = std::time::Instant::now();
    let before = server.fetches.load(Ordering::SeqCst);
    for _ in 0..20 {
        power.set(Mode::Hibernating);
        tokio::time::sleep(Duration::from_millis(5)).await;
        power.set(Mode::Active);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let fetched = server.fetches.load(Ordering::SeqCst) - before;
    let allowed = started.elapsed().as_millis() / POLL_INTERVAL.as_millis() + 1;
    assert!(
        fetched as u128 <= allowed,
        "{fetched} fetches, {allowed} allowed"
    );
    server.wait_for_trips(9).await;
}

#[tokio::test]
async fn nats_may_start_late_and_come_back() {
    let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = reserved.local_addr().unwrap();
    drop(reserved);
    let power = Power::default();
    let listening = tokio::spawn(nats::listen(
        address.to_string().parse().unwrap(),
        power.clone(),
    ));
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut nats = NatsServer::start(address).await;
    assert_eq!(nats.request("hibernate").await, "hibernating");
    assert_eq!(power.mode(), Mode::Hibernating);
    // Losing the connection changes nothing; afterwards messages arrive again.
    nats.deliver.send("disconnect").unwrap();
    assert_eq!(nats.request("wake").await, "active");
    assert_eq!(power.mode(), Mode::Active);
    assert!(!listening.is_finished());
    nats.task.abort();
}
