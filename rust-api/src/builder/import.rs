//! Copies GTFS files into tables.

use std::{collections::HashMap, path::Path};

use anyhow::ensure;
use rusqlite::{Connection, ToSql, params_from_iter, types::Assign};

use super::{
    archive::{Archive, Fields},
    progress::Progress,
};

/// How a table column is derived from the requested CSV columns.
enum Source {
    /// The n-th CSV column, unchanged.
    Text(usize),
    /// A number, or NULL if it cannot be read.
    Real(usize),
    /// A whole number; rows without one are skipped.
    Integer(usize),
    AgencyId(usize),
    AgencyName(usize),
    /// The first non-empty value from this column onwards.
    FirstFilled(usize),
}

use Source::{AgencyId, AgencyName, FirstFilled, Integer, Real, Text};

pub struct Table {
    pub file: &'static str,
    name: &'static str,
    csv_columns: &'static [&'static str],
    sources: &'static [Source],
}

pub const TABLES: [Table; 6] = [
    Table {
        file: "routes.txt",
        name: "routes",
        csv_columns: &[
            "route_id",
            "agency_id",
            "route_short_name",
            "route_long_name",
            "route_desc",
            "route_type",
            "route_color",
            "route_text_color",
        ],
        sources: &[
            Text(0),
            AgencyId(1),
            AgencyName(1),
            Text(2),
            Text(3),
            Text(4),
            Text(5),
            Text(6),
            Text(7),
        ],
    },
    Table {
        file: "trips.txt",
        name: "trips",
        csv_columns: &[
            "trip_id",
            "route_id",
            "service_id",
            "direction_id",
            "trip_headsign",
            "trip_short_name",
            "shape_id",
        ],
        sources: &[
            Text(0),
            Text(1),
            Text(2),
            Text(3),
            Text(4),
            Text(5),
            Text(6),
        ],
    },
    Table {
        file: "stops.txt",
        name: "stops",
        csv_columns: &[
            "stop_id",
            "stop_code",
            "stop_name",
            "stop_desc",
            "stop_lat",
            "stop_lon",
            "zone_id",
            "location_type",
            "parent_station",
            "platform_code",
            // Not standard GTFS; whichever is present provides the city.
            "municipality",
            "city",
            "locality",
            "town",
            "stop_city",
            "gemeente",
            "woonplaats",
        ],
        sources: &[
            Text(0),
            Text(1),
            Text(2),
            Text(3),
            Real(4),
            Real(5),
            Text(6),
            Text(7),
            Text(8),
            Text(9),
            FirstFilled(10),
        ],
    },
    Table {
        file: "stop_times.txt",
        name: "stop_times",
        csv_columns: &[
            "trip_id",
            "stop_id",
            "stop_sequence",
            "arrival_time",
            "departure_time",
            "pickup_type",
            "drop_off_type",
        ],
        sources: &[
            Text(0),
            Text(1),
            Integer(2),
            Text(3),
            Text(4),
            Text(5),
            Text(6),
        ],
    },
    Table {
        file: "calendar.txt",
        name: "calendar",
        csv_columns: &[
            "service_id",
            "monday",
            "tuesday",
            "wednesday",
            "thursday",
            "friday",
            "saturday",
            "sunday",
            "start_date",
            "end_date",
        ],
        sources: &[
            Text(0),
            Text(1),
            Text(2),
            Text(3),
            Text(4),
            Text(5),
            Text(6),
            Text(7),
            Text(8),
            Text(9),
        ],
    },
    Table {
        file: "calendar_dates.txt",
        name: "calendar_dates",
        csv_columns: &["service_id", "date", "exception_type"],
        sources: &[Text(0), Text(1), Text(2)],
    },
];

pub type Agencies = HashMap<String, String>;

pub fn agencies(archive: &mut Archive) -> anyhow::Result<Agencies> {
    let mut agencies = Agencies::new();
    archive.rows("agency.txt", &["agency_id", "agency_name"], |row, _, _| {
        let name = row
            .get(1)
            .filter(|name| !name.is_empty())
            .unwrap_or("Unknown");
        let id = row.get(0).unwrap_or_default();
        agencies.insert(id.trim().to_owned(), name.trim().to_owned());
        Ok(())
    })?;
    Ok(agencies)
}

impl Source {
    /// `None` means the row is unusable and must be skipped.
    fn value<'a>(
        &self,
        row: &Fields<'a>,
        width: usize,
        agencies: &'a Agencies,
    ) -> Option<Cell<'a>> {
        let trimmed = |column: usize| row.get(column).unwrap_or_default().trim();
        Some(match *self {
            Text(column) => Cell::Text(row.get(column)),
            Real(column) => trimmed(column).parse().map_or(Cell::Text(None), Cell::Real),
            Integer(column) => Cell::Integer(row.get(column)?.trim().parse().ok()?),
            AgencyId(column) => Cell::Text(Some(trimmed(column))),
            AgencyName(column) => {
                // With a single agency, routes may leave the ID out; it is then
                // stored under the empty ID and found the same way.
                let name = agencies
                    .get(trimmed(column))
                    .map_or("Unknown", String::as_str);
                Cell::Text(Some(name))
            }
            FirstFilled(first) => {
                let filled = (first..width).map(trimmed).find(|value| !value.is_empty());
                Cell::Text(Some(filled.unwrap_or_default()))
            }
        })
    }
}

/// Borrows text from the CSV row, so importing does not allocate per cell.
enum Cell<'a> {
    Text(Option<&'a str>),
    Real(f64),
    Integer(i64),
}

impl ToSql for Cell<'_> {
    fn to_sql(&self, target: Assign<'_>) -> rusqlite::Result<()> {
        match self {
            Cell::Text(text) => text.to_sql(target),
            Cell::Real(number) => number.to_sql(target),
            Cell::Integer(number) => number.to_sql(target),
        }
    }
}

/// Imports one file. A partly imported table is emptied first.
pub fn table(
    connection: &mut Connection,
    archive: &mut Archive,
    table: &Table,
    agencies: &Agencies,
    batch_size: usize,
    progress: &mut Progress,
) -> anyhow::Result<()> {
    connection.execute(&format!("DELETE FROM {}", table.name), [])?;
    let placeholders = vec!["?"; table.sources.len()].join(",");
    let insert = format!(
        "INSERT OR REPLACE INTO {} VALUES ({placeholders})",
        table.name
    );
    let width = table.csv_columns.len();
    let (mut imported, mut skipped) = (0usize, 0usize);

    // Committing in batches keeps transactions bounded. It does not help resuming:
    // an interrupted file starts over.
    connection.execute_batch("BEGIN")?;
    let found = archive.rows(table.file, table.csv_columns, |row, position, size| {
        let cells: Option<Vec<_>> = table
            .sources
            .iter()
            .map(|source| source.value(&row, width, agencies))
            .collect();
        let Some(cells) = cells else {
            skipped += 1;
            return Ok(());
        };
        connection
            .prepare_cached(&insert)?
            .execute(params_from_iter(cells))?;
        imported += 1;
        progress.row(table.file, position, size);
        if imported.is_multiple_of(batch_size) {
            connection.execute_batch("COMMIT; BEGIN")?;
        }
        Ok(())
    })?;
    connection.execute_batch("COMMIT")?;
    if !found {
        tracing::info!(file = table.file, "not in the archive; skipping");
    } else {
        tracing::info!(file = table.file, rows = imported, skipped, "imported");
    }
    Ok(())
}

/// Applies the optional `stop_id,city` file on top of the imported stops.
pub fn city_overrides(connection: &mut Connection, path: &Path) -> anyhow::Result<()> {
    let transaction = connection.transaction()?;
    transaction.execute("DELETE FROM stop_city_overrides", [])?;
    let mut applied = 0;
    if path.exists() {
        let mut reader = csv::ReaderBuilder::new().flexible(true).from_path(path)?;
        let headers = reader.headers()?.clone();
        let column = |name| {
            headers
                .iter()
                .position(|h| h.trim_start_matches('\u{feff}') == name)
        };
        let (stop_column, city_column) = (column("stop_id"), column("city"));
        ensure!(
            stop_column.is_some() && city_column.is_some(),
            "{} must have the columns stop_id,city",
            path.display()
        );
        for record in reader.records() {
            let record = record?;
            let field = |column: Option<usize>| {
                column
                    .and_then(|c| record.get(c))
                    .unwrap_or_default()
                    .trim()
            };
            let (stop, city) = (field(stop_column), field(city_column));
            if stop.is_empty() || city.is_empty() {
                continue;
            }
            transaction.execute(
                "INSERT OR REPLACE INTO stop_city_overrides VALUES (?,?)",
                [stop, city],
            )?;
            transaction.execute("UPDATE stops SET city=? WHERE stop_id=?", [city, stop])?;
            applied += 1;
        }
    }
    transaction.commit()?;
    tracing::info!(applied, "city overrides applied");
    Ok(())
}
