//! The GTFS zip file: downloading it and reading its CSV members.

use std::{
    fs::{self, File},
    io::{BufReader, Write},
    path::Path,
    time::{Duration, Instant},
};

use anyhow::{Context, ensure};
use csv::StringRecord;
use reqwest::{Client, header};
use zip::ZipArchive;

use super::sync_parent;
use crate::config::BuilderConfig;

/// A smaller file cannot be the national timetable; download it again.
const MIN_ARCHIVE_BYTES: u64 = 1_000_000;

/// Downloads the archive unless a usable one is present or `force` is set.
pub async fn download(target: &Path, config: &BuilderConfig, force: bool) -> anyhow::Result<()> {
    let existing = fs::metadata(target).map_or(0, |metadata| metadata.len());
    if existing > MIN_ARCHIVE_BYTES && !force {
        tracing::info!(archive = %target.display(), megabytes = existing / 1_000_000, "using existing GTFS archive");
        return Ok(());
    }
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    let partial = target.with_extension("zip.part");
    let result = fetch(&partial, config).await.and_then(|()| {
        ZipArchive::new(File::open(&partial)?)
            .context("the download is not a valid zip archive")?;
        fs::rename(&partial, target)?;
        sync_parent(target);
        Ok(())
    });
    if result.is_err() && partial.exists() {
        fs::remove_file(&partial)?;
    }
    result.context("downloading the GTFS archive failed")
}

async fn fetch(partial: &Path, config: &BuilderConfig) -> anyhow::Result<()> {
    tracing::info!(url = config.gtfs_url, "downloading GTFS archive");
    let client = Client::builder()
        .user_agent(&config.user_agent)
        .connect_timeout(Duration::from_secs(30))
        .read_timeout(Duration::from_secs(120))
        .build()?;
    let mut response = client
        .get(&config.gtfs_url)
        .header(header::ACCEPT_ENCODING, "identity")
        .send()
        .await?
        .error_for_status()?;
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
    Ok(())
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
