//! The GTFS zip file: downloading it and reading its CSV members.

use std::{
    fs::{self, File},
    io::{BufReader, Write},
    path::Path,
    time::{Duration, Instant, SystemTime},
};

use anyhow::{Context, ensure};
use csv::StringRecord;
use jiff::{Timestamp, fmt::rfc2822};
use reqwest::{Client, StatusCode, header};
use zip::ZipArchive;

use super::{lock, sync_parent};
use crate::config::BuilderConfig;

/// A smaller file cannot be the national timetable; download it again.
const MIN_ARCHIVE_BYTES: u64 = 1_000_000;

/// Like [`update`], but settles for the existing archive if OVapi cannot be reached.
pub async fn download(target: &Path, config: &BuilderConfig, force: bool) -> anyhow::Result<()> {
    match update(target, config, force).await {
        Err(error) if !force && modified(target).is_some() => {
            tracing::warn!(
                error = format!("{error:#}"),
                "could not check for a newer timetable; using the existing archive, so live updates may not match"
            );
            Ok(())
        }
        result => result,
    }
}

/// Fetches the archive if OVapi has a newer one than the local copy, or always
/// with `force`. Trip IDs change between timetables, and live updates only match
/// the current one.
pub async fn update(target: &Path, config: &BuilderConfig, force: bool) -> anyhow::Result<()> {
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    let _lock = lock(target)?;
    let newer_than = modified(target).filter(|_| !force);
    let partial = target.with_extension("zip.part");
    let result = replace(target, &partial, config, newer_than).await;
    if result.is_err() && partial.exists() {
        fs::remove_file(&partial)?;
    }
    result.context("downloading the GTFS archive failed")
}

/// When the archive was downloaded, if there is a plausible one.
fn modified(archive: &Path) -> Option<SystemTime> {
    let metadata = fs::metadata(archive).ok()?;
    (metadata.len() > MIN_ARCHIVE_BYTES).then(|| metadata.modified().ok())?
}

async fn replace(
    target: &Path,
    partial: &Path,
    config: &BuilderConfig,
    newer_than: Option<SystemTime>,
) -> anyhow::Result<()> {
    if !fetch(partial, config, newer_than).await? {
        tracing::info!(archive = %target.display(), "the GTFS archive is up to date");
        return Ok(());
    }
    ZipArchive::new(File::open(partial)?).context("the download is not a valid zip archive")?;
    fs::rename(partial, target)?;
    sync_parent(target);
    Ok(())
}

/// Returns `false` if there is nothing newer than `newer_than`.
async fn fetch(
    partial: &Path,
    config: &BuilderConfig,
    newer_than: Option<SystemTime>,
) -> anyhow::Result<bool> {
    tracing::info!(url = config.gtfs_url, "requesting GTFS archive");
    let client = Client::builder()
        .user_agent(&config.user_agent)
        .connect_timeout(Duration::from_secs(30))
        .read_timeout(Duration::from_secs(120))
        .build()?;
    let mut request = client
        .get(&config.gtfs_url)
        .header(header::ACCEPT_ENCODING, "identity");
    if let Some(time) = newer_than {
        let time = Timestamp::try_from(time)?;
        let date = rfc2822::DateTimePrinter::new().timestamp_to_rfc9110_string(&time)?;
        request = request.header(header::IF_MODIFIED_SINCE, date);
    }
    let mut response = request.send().await?.error_for_status()?;
    if response.status() == StatusCode::NOT_MODIFIED {
        return Ok(false);
    }
    let total = response.content_length();
    let mut file = File::create(partial)?;
    let mut received = 0;
    let mut last_report = Instant::now();
    while let Some(chunk) = response.chunk().await? {
        file.write_all(&chunk)?;
        received += chunk.len() as u64;
        if last_report.elapsed() >= config.progress_interval {
            last_report = Instant::now();
            tracing::info!(
                megabytes = received / 1_000_000,
                total_mb = total.map(|t| t / 1_000_000),
                "downloading"
            );
        }
    }
    ensure!(
        total.is_none_or(|total| total == received),
        "the download was cut short"
    );
    file.sync_all()?;
    Ok(true)
}

pub struct Archive(ZipArchive<BufReader<File>>);

/// A CSV row whose fields are looked up by position; see [`Archive::rows`].
pub struct Fields<'a> {
    record: &'a StringRecord,
    positions: &'a [Option<usize>],
}

impl<'a> Fields<'a> {
    /// The value of the n-th requested column. A column missing from the file
    /// reads as empty; one missing from a short row reads as `None`.
    pub fn get(&self, column: usize) -> Option<&'a str> {
        match self.positions[column] {
            Some(position) => self.record.get(position),
            None => Some(""),
        }
    }
}

impl Archive {
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        let file = File::open(path).with_context(|| format!("cannot open {}", path.display()))?;
        let archive = ZipArchive::new(BufReader::new(file))
            .context("GTFS archive is not a valid zip file")?;
        Ok(Self(archive))
    }

    /// Calls `visit` with the requested columns of each row, the position in
    /// the file and its size. Returns `false` if the file is not in the archive.
    pub fn rows(
        &mut self,
        file: &str,
        columns: &[&str],
        mut visit: impl FnMut(Fields<'_>, u64, u64) -> anyhow::Result<()>,
    ) -> anyhow::Result<bool> {
        let mut index = None;
        for position in 0..self.0.len() {
            let entry = self.0.by_index(position)?;
            let name = entry.name()?;
            let base_name = name.rsplit('/').next().unwrap_or_default();
            if base_name.eq_ignore_ascii_case(file) {
                index = Some(position);
                break;
            }
        }
        let Some(index) = index else {
            return Ok(false);
        };
        let entry = self.0.by_index(index)?;
        let size = entry.size();
        let mut reader = csv::ReaderBuilder::new().flexible(true).from_reader(entry);
        let headers = reader.headers()?.clone();
        let positions: Vec<_> = columns
            .iter()
            .map(|column| {
                headers
                    .iter()
                    .position(|h| h.trim_start_matches('\u{feff}') == *column)
            })
            .collect();
        let mut record = StringRecord::new();
        while reader
            .read_record(&mut record)
            .with_context(|| format!("cannot read {file}"))?
        {
            let fields = Fields {
                record: &record,
                positions: &positions,
            };
            visit(fields, reader.position().byte(), size)?;
        }
        Ok(true)
    }
}
