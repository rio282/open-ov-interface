//! Same tables and indexes as the Python builder.

pub const TABLES: &str = "
CREATE TABLE IF NOT EXISTS routes (
    route_id TEXT PRIMARY KEY, agency_id TEXT, agency_name TEXT, route_short_name TEXT,
    route_long_name TEXT, route_desc TEXT, route_type TEXT, route_color TEXT, route_text_color TEXT);
CREATE TABLE IF NOT EXISTS trips (
    trip_id TEXT PRIMARY KEY, route_id TEXT NOT NULL, service_id TEXT, direction_id TEXT,
    trip_headsign TEXT, trip_short_name TEXT, shape_id TEXT);
CREATE TABLE IF NOT EXISTS stops (
    stop_id TEXT PRIMARY KEY, stop_code TEXT, stop_name TEXT, stop_desc TEXT, stop_lat REAL,
    stop_lon REAL, zone_id TEXT, location_type TEXT, parent_station TEXT, platform_code TEXT, city TEXT);
CREATE TABLE IF NOT EXISTS stop_times (
    trip_id TEXT NOT NULL, stop_id TEXT NOT NULL, stop_sequence INTEGER NOT NULL, arrival_time TEXT,
    departure_time TEXT, pickup_type TEXT, drop_off_type TEXT,
    PRIMARY KEY (trip_id, stop_sequence)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS calendar (
    service_id TEXT PRIMARY KEY, monday TEXT, tuesday TEXT, wednesday TEXT, thursday TEXT, friday TEXT,
    saturday TEXT, sunday TEXT, start_date TEXT, end_date TEXT);
CREATE TABLE IF NOT EXISTS calendar_dates (service_id TEXT, date TEXT, exception_type TEXT);
CREATE TABLE IF NOT EXISTS stop_city_overrides (stop_id TEXT PRIMARY KEY, city TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS build_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
";

/// The last stop of every trip, so queries need not search for it.
pub const TRIP_ENDS: &str = "
DROP TABLE IF EXISTS trip_ends;
CREATE TABLE trip_ends AS
SELECT st.trip_id, st.stop_id FROM stop_times st
JOIN (SELECT trip_id, MAX(stop_sequence) AS max_sequence FROM stop_times GROUP BY trip_id) last
  ON last.trip_id = st.trip_id AND last.max_sequence = st.stop_sequence;
";

/// Created after the import, which is much faster than maintaining them.
pub const INDEXES: [(&str, &str); 9] = [
    (
        "idx_routes_number",
        "CREATE INDEX IF NOT EXISTS idx_routes_number ON routes (route_short_name)",
    ),
    (
        "idx_routes_type",
        "CREATE INDEX IF NOT EXISTS idx_routes_type ON routes (route_type)",
    ),
    (
        "idx_trips_route",
        "CREATE INDEX IF NOT EXISTS idx_trips_route ON trips (route_id)",
    ),
    (
        "idx_trips_headsign",
        "CREATE INDEX IF NOT EXISTS idx_trips_headsign ON trips (trip_headsign)",
    ),
    (
        "idx_stop_times_stop_trip",
        "CREATE INDEX IF NOT EXISTS idx_stop_times_stop_trip ON stop_times (stop_id, trip_id)",
    ),
    (
        "idx_stops_name",
        "CREATE INDEX IF NOT EXISTS idx_stops_name ON stops (stop_name)",
    ),
    (
        "idx_stops_city",
        "CREATE INDEX IF NOT EXISTS idx_stops_city ON stops (city)",
    ),
    (
        "idx_calendar_dates_date",
        "CREATE INDEX IF NOT EXISTS idx_calendar_dates_date ON calendar_dates (date)",
    ),
    (
        "idx_trip_ends_trip",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_trip_ends_trip ON trip_ends (trip_id)",
    ),
];
