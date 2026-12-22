# API reference and compatibility

All endpoints are `GET` (and `HEAD`), need no authentication and return JSON. `*` marks required parameters.
Every row is implemented under the same path as in Python, with the same parameters and response fields.

| Endpoint | Parameters | Response | Tested against Python |
|---|---|---|---|
| `/api/departures` | `stop_id`*, `route_id`, `destination`, `direction_id`, `towards_stop_id`, `towards_station`, `limit` 1–100 (12), `before_epoch` | `stop`, `departures[]`, `count`, `earlier_available`, `next_before_epoch`, `timezone`, `realtime` | recorded and real data |
| `/api/concise/departures` | `stop_id`*, `direction_id`* | `stop_id`, `direction_id`, `generated_at`, `realtime_available`, up to 3 `departures[]` | recorded |
| `/api/stops` | `q` (≤100 characters), `city`, `limit` 1–100 (30) | `count`, `stops[]` | recorded and real data |
| `/api/cities` | | `count`, `cities[]` | recorded and real data |
| `/api/options/lines` | `stop_id`* | `count`, `lines[]` | recorded and real data |
| `/api/options/destinations` | `stop_id`* | `count`, `destinations[]` | recorded and real data |
| `/api/options/routes` | `stop_id`*, `destination`* | `count`, `lines[]` | recorded |
| `/api/route/{route_id}/destinations` | `stop_id`* | `destinations[]` with `trip_count` | recorded |
| `/api/realtime/status` | | Live feed health | recorded |
| `/` | | Service info, or the web page with `--web` | recorded |
| `/docs`, `/redoc`, `/openapi.json`, `/assets/*` | | Documentation and page assets | served; content not compared |

Direction filters: `direction_id` wins over `towards_stop_id`, which wins over `towards_station`.
To page back, pass `next_before_epoch` as `before_epoch`; these pages have no `count` or `timezone`.

`realtime_status` is one of `scheduled_only`, `updated`, `cancelled`, `skipped`, `no_data`, `no_prediction`.

| Status | Meaning |
|---|---|
| 404 | Unknown stop (departure endpoints) or unknown path |
| 422 | Invalid parameters; `detail` lists each one |
| 503 | Too busy, query took too long, or no database. New; Python returned 500 or kept waiting |

## Differences from Python

Approved fixes:

- Trips of the previous service day are shown after midnight, and count as earlier departures of today.
- Live data applies only to the service day it was published for.

- A known delay applies to all later stops of the trip, as GTFS-Realtime prescribes. Python showed
  `no_prediction` there. OVapi lists only the stops around a vehicle, so this affects most live departures.
- While hibernating (only possible with NATS), timetable requests return `503` and the status shows `"enabled": false`.
- The server refreshes its timetable every night; Python needed a manual `--build`.
- In the web page, each page of earlier departures is added above the previous one instead of below it.

Side effects of the rewrite:

- `cached_keys` in the status is lower, because the copies that caused the leak are gone.
- `last_error` is a short description instead of raw exception text.
- Unexpected errors return JSON instead of plain text, and `HEAD` works.
- Lines and destinations with equal sort keys have a fixed order.
- A database without the `trip_ends` table (from a very old build) must be rebuilt; Python added the table itself.

Known behaviour kept from Python, each a candidate for a later decision:

- Paging back can skip departures at exactly the same second as the first one on the page.
- `%` and `_` in a stop search act as wildcards.
- Trips past midnight can be an hour off on the two nights the clock changes.
- `/api/cities` is empty, because the national feed has no city names. `stop_city_overrides.csv` can add them.
