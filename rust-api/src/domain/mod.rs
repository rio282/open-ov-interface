//! Timetable rules without I/O.

pub mod departures;
pub mod time;

/// Human-readable name for a GTFS `route_type`.
pub fn mode_name(route_type: Option<&str>) -> String {
    let code = route_type
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or(-1);
    let name = match code {
        0 => "Tram",
        1 => "Metro",
        2 => "Rail",
        3 => "Bus",
        4 => "Ferry",
        5 => "Cable tram",
        6 => "Gondola",
        7 => "Funicular",
        other => return format!("Type {other}"),
    };
    name.to_owned()
}
