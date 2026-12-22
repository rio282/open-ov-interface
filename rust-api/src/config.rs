//! Settings from environment variables, validated at startup.

use std::{path::PathBuf, str::FromStr, time::Duration};

use anyhow::{Context, bail};
use async_nats::ServerAddr;

use crate::refresh::Schedule;

const DEFAULT_USER_AGENT: &str = "OVapi-Departure-Board/1.0 (personal project)";

#[derive(Debug, Clone)]
pub struct Config {
    /// Holds the GTFS archive, the database and optional city overrides.
    pub data_dir: PathBuf,
    pub realtime: RealtimeConfig,
    pub queries: QueryConfig,
    pub builder: BuilderConfig,
    pub refresh: Option<RefreshConfig>,
    /// Where to listen for `wake` and `hibernate`. May contain a password.
    pub nats: Option<ServerAddr>,
    pub json_logs: bool,
}

/// The nightly timetable refresh of a running server.
#[derive(Debug, Clone)]
pub struct RefreshConfig {
    pub schedule: Schedule,
    pub builder: BuilderConfig,
}

#[derive(Debug, Clone)]
pub struct RealtimeConfig {
    pub feed_url: String,
    pub user_agent: String,
    pub poll_interval: Duration,
}

#[derive(Debug, Clone)]
pub struct QueryConfig {
    pub max_concurrent: usize,
    pub timeout: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuildMode {
    /// Fastest import; an interrupted build may have to start over.
    Fast,
    /// Durable checkpoints and low memory use, for a Raspberry Pi.
    Safe,
}

#[derive(Debug, Clone)]
pub struct BuilderConfig {
    pub gtfs_url: String,
    pub user_agent: String,
    pub mode: BuildMode,
    pub batch_size: usize,
    pub cache_kib: u32,
    pub progress_interval: Duration,
    pub discard_partial: bool,
    /// Keep a partial build that cannot be resumed, instead of deleting it.
    pub keep_unusable: bool,
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    fn from_lookup(get: impl Fn(&str) -> Option<String>) -> anyhow::Result<Self> {
        let get = |name: &str| get(name).filter(|value| !value.trim().is_empty());
        let user_agent = get("OVAPI_USER_AGENT").unwrap_or_else(|| DEFAULT_USER_AGENT.into());
        let mode = match get("BUILD_MODE")
            .map(|m| m.trim().to_lowercase())
            .as_deref()
        {
            None | Some("fast") => BuildMode::Fast,
            Some("safe") => BuildMode::Safe,
            Some(_) => bail!("BUILD_MODE must be either 'fast' or 'safe'"),
        };
        let refresh = schedule(&get)?
            .map(|schedule| -> anyhow::Result<_> {
                // Runs next to the server and unattended: go easy on memory, log
                // little, and do not let unusable files pile up.
                let builder = BuilderConfig {
                    progress_interval: Duration::from_secs(60),
                    discard_partial: false,
                    keep_unusable: false,
                    ..builder(&get, BuildMode::Safe, &user_agent)?
                };
                Ok(RefreshConfig { schedule, builder })
            })
            .transpose()?;

        Ok(Self {
            data_dir: get("OVAPI_DATA_DIR").map_or_else(|| "src/resources".into(), PathBuf::from),
            realtime: RealtimeConfig {
                feed_url: url(
                    &get,
                    "OVAPI_TRIP_UPDATES_URL",
                    "https://gtfs.ovapi.nl/nl/tripUpdates.pb",
                )?,
                user_agent: user_agent.clone(),
                poll_interval: Duration::from_secs(
                    number(&get, "OVAPI_TRIP_UPDATES_INTERVAL", 60u64)?.max(30),
                ),
            },
            queries: QueryConfig {
                max_concurrent: number(&get, "OVAPI_MAX_CONCURRENT_QUERIES", 4usize)?.clamp(1, 256),
                timeout: Duration::from_secs(
                    number(&get, "OVAPI_QUERY_TIMEOUT_SECS", 15u64)?.clamp(1, 300),
                ),
            },
            builder: builder(&get, mode, &user_agent)?,
            refresh,
            nats: nats(&get)?,
            json_logs: match get("OVAPI_LOG_FORMAT").as_deref() {
                None | Some("text") => false,
                Some("json") => true,
                Some(_) => bail!("OVAPI_LOG_FORMAT must be either 'text' or 'json'"),
            },
        })
    }

    pub fn database(&self) -> PathBuf {
        self.data_dir.join("gtfs_nl.db")
    }
}

fn builder(
    get: &impl Fn(&str) -> Option<String>,
    mode: BuildMode,
    user_agent: &str,
) -> anyhow::Result<BuilderConfig> {
    let (batch_size, cache_kib) = match mode {
        BuildMode::Fast => (200_000, 131_072),
        // Each batch flushes the disk several times, which is slow and wearing
        // on an SD card.
        BuildMode::Safe => (500_000, 16_384),
    };
    let progress: f64 = number(get, "OVAPI_PROGRESS_INTERVAL", 2.0)?;
    Ok(BuilderConfig {
        gtfs_url: url(
            get,
            "OVAPI_GTFS_URL",
            "https://gtfs.ovapi.nl/nl/gtfs-nl.zip",
        )?,
        user_agent: user_agent.to_owned(),
        mode,
        batch_size: number(get, "OVAPI_BATCH_SIZE", batch_size)?.max(1_000),
        cache_kib: number(get, "OVAPI_SQLITE_CACHE_KIB", cache_kib)?
            .clamp(4 * 1024, i32::MAX as u32),
        progress_interval: Duration::try_from_secs_f64(progress.max(0.5))
            .context("OVAPI_PROGRESS_INTERVAL is out of range")?,
        discard_partial: get("OVAPI_DISCARD_BUILD").as_deref() == Some("1"),
        keep_unusable: true,
    })
}

/// `None` means `off`.
fn schedule(get: &impl Fn(&str) -> Option<String>) -> anyhow::Result<Option<Schedule>> {
    let value = get("OVAPI_TIMETABLE_REFRESH").unwrap_or_else(|| "04:00".into());
    let value = value.trim();
    if value.eq_ignore_ascii_case("off") {
        return Ok(None);
    }
    value.parse().map(Some).context(
        "OVAPI_TIMETABLE_REFRESH must be a time such as 04:00, days and a time such as mon,thu 04:00, or off",
    )
}

/// The error leaves out the value, because it may contain a password.
fn nats(get: &impl Fn(&str) -> Option<String>) -> anyhow::Result<Option<ServerAddr>> {
    get("OVAPI_NATS_URL")
        .map(|value| value.trim().parse())
        .transpose()
        .map_err(|_| anyhow::anyhow!("OVAPI_NATS_URL is not a valid NATS address"))
}

fn number<T>(get: &impl Fn(&str) -> Option<String>, name: &str, default: T) -> anyhow::Result<T>
where
    T: FromStr,
{
    match get(name) {
        None => Ok(default),
        Some(value) => match value.trim().parse() {
            Ok(number) => Ok(number),
            Err(_) => bail!("{name} is not a valid number: {value:?}"),
        },
    }
}

fn url(get: &impl Fn(&str) -> Option<String>, name: &str, default: &str) -> anyhow::Result<String> {
    let value = get(name).unwrap_or_else(|| default.into());
    let parsed =
        reqwest::Url::parse(&value).with_context(|| format!("{name} is not a valid URL"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        bail!("{name} must be an http or https URL");
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(pairs: &[(&str, &str)]) -> anyhow::Result<Config> {
        Config::from_lookup(|name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_owned())
        })
    }

    #[test]
    fn defaults_match_python() {
        let config = config(&[]).unwrap();
        assert_eq!(config.realtime.poll_interval, Duration::from_secs(60));
        assert_eq!(config.builder.mode, BuildMode::Fast);
        assert_eq!(config.builder.batch_size, 200_000);
        assert_eq!(config.builder.cache_kib, 131_072);
    }

    #[test]
    fn safe_mode_changes_defaults_and_minimums_apply() {
        let config = config(&[
            ("BUILD_MODE", " SAFE "),
            ("OVAPI_TRIP_UPDATES_INTERVAL", "5"),
            ("OVAPI_BATCH_SIZE", "1"),
        ])
        .unwrap();
        assert_eq!(config.builder.mode, BuildMode::Safe);
        assert_eq!(config.builder.cache_kib, 16_384);
        assert_eq!(config.builder.batch_size, 1_000);
        assert_eq!(config.realtime.poll_interval, Duration::from_secs(30));
    }

    #[test]
    fn the_nightly_refresh_is_gentle_and_can_be_moved_or_turned_off() {
        let refresh = config(&[("OVAPI_DISCARD_BUILD", "1")]).unwrap().refresh;
        let refresh = refresh.unwrap();
        assert_eq!(refresh.schedule, "04:00".parse().unwrap());
        assert_eq!(refresh.builder.mode, BuildMode::Safe);
        assert_eq!(refresh.builder.cache_kib, 16_384);
        assert!(!refresh.builder.keep_unusable && !refresh.builder.discard_partial);

        let at = |value| {
            config(&[("OVAPI_TIMETABLE_REFRESH", value)])
                .unwrap()
                .refresh
        };
        assert_eq!(
            at("sun 23:15").unwrap().schedule,
            "sun 23:15".parse().unwrap()
        );
        assert!(at(" OFF ").is_none());
    }

    #[test]
    fn nats_is_optional_and_its_password_stays_out_of_errors() {
        assert!(config(&[]).unwrap().nats.is_none());
        let nats = |value| config(&[("OVAPI_NATS_URL", value)]).map(|config| config.nats);
        let server = nats("192.168.1.5").unwrap().unwrap();
        assert_eq!((server.host(), server.port()), ("192.168.1.5", 4222));
        let error = nats("nats://user:hunter2@:bad").unwrap_err();
        assert!(!format!("{error:#}").contains("hunter2"));
    }

    #[test]
    fn invalid_values_are_rejected() {
        for pair in [
            ("OVAPI_TIMETABLE_REFRESH", "25:00"),
            ("OVAPI_TIMETABLE_REFRESH", "4am"),
            ("OVAPI_NATS_URL", "http://localhost"),
            ("BUILD_MODE", "turbo"),
            ("OVAPI_TRIP_UPDATES_INTERVAL", "soon"),
            ("OVAPI_TRIP_UPDATES_URL", "file:///etc/passwd"),
            ("OVAPI_PROGRESS_INTERVAL", "inf"),
            ("OVAPI_LOG_FORMAT", "xml"),
        ] {
            assert!(config(&[pair]).is_err(), "{pair:?}");
        }
    }
}
