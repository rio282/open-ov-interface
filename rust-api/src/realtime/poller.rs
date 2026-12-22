use std::time::Duration;

use jiff::{Timestamp, fmt::rfc2822};
use reqwest::{Client, Response, StatusCode, header};
use tokio::time::{Instant, sleep_until};

use super::{Realtime, Snapshot};
use crate::power::{Mode, Power};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const READ_TIMEOUT: Duration = Duration::from_secs(30);
const TOTAL_TIMEOUT: Duration = Duration::from_secs(120);
/// The national feed is about 3 MB; anything near this is not that feed.
const MAX_FEED_BYTES: usize = 64 * 1024 * 1024;
const MAX_BACKOFF: Duration = Duration::from_secs(15 * 60);
const MAX_RETRY_AFTER: Duration = Duration::from_secs(60 * 60);

#[derive(Debug, thiserror::Error)]
enum RefreshError {
    #[error("feed returned HTTP {status}")]
    Status {
        status: StatusCode,
        retry_after: Option<Duration>,
    },
    #[error("feed could not be downloaded")]
    Download(#[from] reqwest::Error),
    #[error("feed is larger than {MAX_FEED_BYTES} bytes")]
    TooLarge,
    #[error("feed is not a valid GTFS-Realtime message")]
    Decode(#[from] prost::DecodeError),
    #[error("feed decoder stopped unexpectedly")]
    Task(#[from] tokio::task::JoinError),
}

impl Realtime {
    /// Polls while the server is active, until the task is dropped or aborted.
    /// After a failure the last good feed stays in use.
    pub async fn poll(self, power: Power) -> Result<(), reqwest::Error> {
        let mut failures = 0;
        // Kept while hibernating: OVapi blocks clients that ask too often, also
        // if they do so by waking up often.
        let mut next = Instant::now();
        loop {
            power.until(Mode::Active).await;
            self.wake();
            let client = Client::builder()
                .user_agent(&self.config.user_agent)
                .connect_timeout(CONNECT_TIMEOUT)
                .read_timeout(READ_TIMEOUT)
                .timeout(TOTAL_TIMEOUT)
                .build()?;
            tokio::select! {
                biased;
                () = power.until(Mode::Hibernating) => {}
                () = self.poll_with(&client, &mut next, &mut failures) => {}
            }
            self.hibernate();
        }
    }

    async fn poll_with(&self, client: &Client, next: &mut Instant, failures: &mut u32) {
        let interval = self.config.poll_interval;
        loop {
            sleep_until(*next).await;
            // Also counts if hibernation interrupts the request.
            *next = Instant::now() + interval;
            let wait = match self.refresh(client).await {
                Ok(()) => {
                    *failures = 0;
                    interval
                }
                Err(error) => {
                    *failures += 1;
                    let wait = retry_delay(&error, interval, *failures);
                    self.write(|state| {
                        state.failed_count += 1;
                        state.last_error = Some(error.to_string());
                        if let RefreshError::Status { status, .. } = &error {
                            state.last_status_code = Some(status.as_u16());
                        }
                    });
                    tracing::warn!(
                        error = &error as &dyn std::error::Error,
                        retry_in_seconds = wait.as_secs(),
                        "trip updates refresh failed; keeping the last good feed"
                    );
                    wait
                }
            };
            *next = Instant::now() + wait;
        }
    }

    async fn refresh(&self, client: &Client) -> Result<(), RefreshError> {
        let mut request = client
            .get(&self.config.feed_url)
            .header(header::ACCEPT, "application/x-protobuf");
        let (etag, last_modified) =
            self.read(|state| (state.etag.clone(), state.last_modified.clone()));
        if let Some(etag) = etag {
            request = request.header(header::IF_NONE_MATCH, etag);
        }
        if let Some(last_modified) = last_modified {
            request = request.header(header::IF_MODIFIED_SINCE, last_modified);
        }

        let mut response = request.send().await?;
        let status = response.status();
        if status == StatusCode::NOT_MODIFIED {
            self.write(|state| {
                state.last_success = Some(Timestamp::now().as_second());
                state.last_status_code = Some(status.as_u16());
                state.last_error = None;
                state.refresh_count += 1;
                state.unchanged_count += 1;
            });
            return Ok(());
        }
        if !status.is_success() {
            return Err(RefreshError::Status {
                status,
                retry_after: retry_after(&response),
            });
        }

        let mut payload = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if payload.len() + chunk.len() > MAX_FEED_BYTES {
                return Err(RefreshError::TooLarge);
            }
            payload.extend_from_slice(&chunk);
        }
        let bytes = payload.len();
        // Decoding takes a while on a small device; keep it off the server threads.
        let snapshot = tokio::task::spawn_blocking(move || Snapshot::decode(&payload)).await??;
        tracing::info!(
            trip_updates = snapshot.trip_updates,
            cached_keys = snapshot.cached_keys,
            bytes,
            "loaded trip updates"
        );
        self.store(snapshot, bytes, Timestamp::now().as_second());
        let validator = |name| header_text(&response, name);
        let (etag, last_modified) = (validator(header::ETAG), validator(header::LAST_MODIFIED));
        self.write(|state| {
            state.etag = etag;
            state.last_modified = last_modified;
        });
        Ok(())
    }
}

fn header_text(response: &Response, name: header::HeaderName) -> Option<String> {
    Some(response.headers().get(name)?.to_str().ok()?.to_owned())
}

/// `Retry-After` is either a number of seconds or an HTTP date.
fn retry_after(response: &Response) -> Option<Duration> {
    let text = header_text(response, header::RETRY_AFTER)?;
    parse_retry_after(&text, Timestamp::now())
}

fn parse_retry_after(text: &str, now: Timestamp) -> Option<Duration> {
    if let Ok(seconds) = text.trim().parse() {
        return Some(Duration::from_secs(seconds));
    }
    let at = rfc2822::parse(text.trim()).ok()?.timestamp();
    Duration::try_from(at.duration_since(now)).ok()
}

fn retry_delay(error: &RefreshError, interval: Duration, failures: u32) -> Duration {
    if let RefreshError::Status {
        retry_after: Some(wait),
        ..
    } = error
    {
        return (*wait).clamp(interval, MAX_RETRY_AFTER);
    }
    let doubled = interval.saturating_mul(2u32.saturating_pow(failures.saturating_sub(1)));
    doubled.min(MAX_BACKOFF.max(interval))
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: Duration = Duration::from_secs(60);

    #[test]
    fn backs_off_exponentially_up_to_a_limit() {
        let waits = [1, 2, 3, 10, u32::MAX]
            .map(|failures| retry_delay(&RefreshError::TooLarge, MINUTE, failures).as_secs());
        assert_eq!(waits, [60, 120, 240, 900, 900]);
    }

    #[test]
    fn honours_retry_after_within_reason() {
        let wait = |seconds| {
            let error = RefreshError::Status {
                status: StatusCode::TOO_MANY_REQUESTS,
                retry_after: Some(Duration::from_secs(seconds)),
            };
            retry_delay(&error, MINUTE, 1).as_secs()
        };
        assert_eq!([wait(5), wait(300), wait(999_999)], [60, 300, 3600]);
    }

    #[test]
    fn reads_both_retry_after_formats() {
        let now: Timestamp = "2026-12-22T12:00:00Z".parse().unwrap();
        assert_eq!(parse_retry_after("90", now), Some(Duration::from_secs(90)));
        assert_eq!(
            parse_retry_after("Tue, 22 Dec 2026 12:05:00 GMT", now),
            Some(Duration::from_secs(300))
        );
        assert_eq!(parse_retry_after("later", now), None);
    }
}
