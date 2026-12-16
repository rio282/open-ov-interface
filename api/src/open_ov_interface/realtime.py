"""OVapi GTFS-Realtime TripUpdates polling and in-memory cache."""

from __future__ import annotations

import logging
import os
import threading
import time

from datetime import datetime
from typing import Any

import requests

FEED_URL = "https://gtfs.ovapi.nl/nl/tripUpdates.pb"

USER_AGENT = os.getenv(
    "OVAPI_USER_AGENT",
    "OVapi-Departure-Board/1.0 (personal project)"
)

# Default: 60 seconds. Minimum: 30 seconds.
POLL_SECONDS = max(
    30,
    int(os.getenv("OVAPI_TRIP_UPDATES_INTERVAL", "60"))
)

CONNECT_TIMEOUT = 10
READ_TIMEOUT = 30

log = logging.getLogger("ovapi.realtime")

try:
    from google.transit import gtfs_realtime_pb2
except ImportError:
    gtfs_realtime_pb2 = None


class TripUpdateCache:

    def __init__(self) -> None:
        self._lock = threading.RLock()

        # Cache keys:
        # (trip_id, service_date, "seq", stop_sequence)
        # (trip_id, service_date, "stop", stop_id)
        # (trip_id, service_date, "trip")

        self._updates: dict[tuple, dict[str, Any]] = {}

        # HTTP conditional request state.
        self._etag: str | None = None
        self._last_modified: str | None = None

        # Refresh monitoring.
        self._last_success: float | None = None
        self._last_changed: float | None = None
        self._last_error: str | None = None
        self._last_status_code: int | None = None

        self._entity_count = 0
        self._download_bytes = 0
        self._refresh_count = 0
        self._unchanged_count = 0
        self._failed_count = 0

        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

        self._session = requests.Session()

        self._session.headers.update({
            "User-Agent": USER_AGENT,
            "Accept": "application/x-protobuf",
            "Accept-Encoding": "gzip"
        })

    # ---------------------------------------------------------
    # Date handling
    # ---------------------------------------------------------

    @staticmethod
    def _date_key(value: str | None) -> str | None:
        if not value:
            return None

        value = value.strip()

        if len(value) == 8 and value.isdigit():
            return value

        try:
            return datetime.fromisoformat(value).strftime("%Y%m%d")
        except ValueError:
            return value.replace("-", "")

    # ---------------------------------------------------------
    # GTFS-Realtime protobuf parsing
    # ---------------------------------------------------------

    def _parse(
            self,
            payload: bytes
    ) -> tuple[dict[tuple, dict[str, Any]], int]:

        if gtfs_realtime_pb2 is None:
            raise RuntimeError(
                "Missing dependency: install gtfs-realtime-bindings"
            )

        feed = gtfs_realtime_pb2.FeedMessage()
        feed.ParseFromString(payload)

        updates: dict[tuple, dict[str, Any]] = {}
        entities = 0

        for entity in feed.entity:

            if not entity.HasField("trip_update"):
                continue

            tu = entity.trip_update
            trip = tu.trip

            trip_id = trip.trip_id or ""

            if not trip_id:
                continue

            start_date = self._date_key(trip.start_date)

            relationship = int(trip.schedule_relationship)

            # GTFS-Realtime TripDescriptor:
            # 3 = CANCELED
            cancelled = relationship == 3

            entities += 1

            trip_meta = {
                "trip_id": trip_id,
                "start_date": start_date,
                "cancelled": cancelled,
                "schedule_relationship": relationship
            }

            # Keep trip-level cancellations even if no stop
            # updates are present.
            updates[
                (trip_id, start_date, "trip")
            ] = trip_meta

            propagated_delay = None

            stop_updates = sorted(
                tu.stop_time_update,
                key=lambda x: (
                    x.stop_sequence
                    if x.HasField("stop_sequence")
                    else 2 ** 31
                )
            )

            for stu in stop_updates:

                seq = (
                    int(stu.stop_sequence)
                    if stu.HasField("stop_sequence")
                    else None
                )

                stop_id = stu.stop_id or None

                status = int(stu.schedule_relationship)

                # 1 = SKIPPED
                # 2 = NO_DATA
                if status == 2:
                    propagated_delay = None

                event = None

                if (
                        stu.HasField("departure")
                        and (
                        stu.departure.HasField("time")
                        or stu.departure.HasField("delay")
                )
                ):
                    event = stu.departure

                elif (
                        stu.HasField("arrival")
                        and (
                                stu.arrival.HasField("time")
                                or stu.arrival.HasField("delay")
                        )
                ):
                    event = stu.arrival

                expected_epoch = (
                    int(event.time)
                    if event is not None and event.HasField("time")
                    else None
                )

                delay = (
                    int(event.delay)
                    if event is not None and event.HasField("delay")
                    else None
                )

                if delay is not None:
                    propagated_delay = delay

                elif (
                        expected_epoch is None
                        and propagated_delay is not None
                        and status != 2
                ):
                    delay = propagated_delay

                item = {
                    **trip_meta,
                    "stop_sequence": seq,
                    "stop_id": stop_id,
                    "skipped": status == 1,
                    "no_data": status == 2,
                    "expected_epoch": expected_epoch,
                    "delay_seconds": delay
                }

                if seq is not None:
                    updates[
                        (trip_id, start_date, "seq", seq)
                    ] = item

                    # Fallback for feeds without start_date.
                    updates.setdefault(
                        (trip_id, None, "seq", seq),
                        item
                    )

                if stop_id:
                    updates[
                        (trip_id, start_date, "stop", stop_id)
                    ] = item

                    updates.setdefault(
                        (trip_id, None, "stop", stop_id),
                        item
                    )

        return updates, entities

    # ---------------------------------------------------------
    # Feed refresh
    # ---------------------------------------------------------

    def refresh(self) -> None:

        if gtfs_realtime_pb2 is None:
            raise RuntimeError(
                "Missing dependency: "
                "pip install gtfs-realtime-bindings"
            )

        headers = {}

        # Prefer ETag validation when supported.
        if self._etag:
            headers["If-None-Match"] = self._etag

        # Last-Modified is also supported as a fallback.
        if self._last_modified:
            headers["If-Modified-Since"] = self._last_modified

        response = self._session.get(
            FEED_URL,
            headers=headers,
            timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)
        )

        try:

            # HTTP 304: the feed has not changed.
            if response.status_code == 304:
                with self._lock:
                    self._last_success = time.time()
                    self._last_status_code = 304
                    self._refresh_count += 1
                    self._unchanged_count += 1
                    self._last_error = None

                log.debug("TripUpdates unchanged (HTTP 304)")
                return

            response.raise_for_status()

            # Parse outside the lock so API lookups can continue
            # using the previous cache while the new feed is decoded.
            payload = response.content

            updates, entity_count = self._parse(payload)

            new_etag = response.headers.get("ETag")
            new_last_modified = response.headers.get("Last-Modified")

            now = time.time()

            # Atomically replace the complete cache.
            with self._lock:

                self._updates = updates
                self._entity_count = entity_count

                if new_etag:
                    self._etag = new_etag

                if new_last_modified:
                    self._last_modified = new_last_modified

                self._last_success = now
                self._last_changed = now

                self._last_status_code = response.status_code
                self._download_bytes = len(payload)

                self._refresh_count += 1
                self._last_error = None

            log.info(
                "Loaded %d TripUpdate entities "
                "(%d cached keys, %.2f MB)",
                entity_count,
                len(updates),
                len(payload) / 1_000_000
            )

        finally:
            response.close()

    # ---------------------------------------------------------
    # Background polling
    # ---------------------------------------------------------

    def _run(self) -> None:

        # Fetch immediately on startup.
        while not self._stop.is_set():

            try:
                self.refresh()

            except Exception as exc:

                with self._lock:
                    self._last_error = str(exc)
                    self._failed_count += 1

                log.exception(
                    "TripUpdates refresh failed; "
                    "retaining last successful cache"
                )

            self._stop.wait(POLL_SECONDS)

    def start(self) -> None:

        if self._thread and self._thread.is_alive():
            return

        self._stop.clear()

        self._thread = threading.Thread(
            target=self._run,
            name="ovapi-tripupdates",
            daemon=True
        )

        self._thread.start()

        log.info(
            "TripUpdates polling started (interval: %s seconds)",
            POLL_SECONDS
        )

    def stop(self) -> None:

        self._stop.set()

        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=READ_TIMEOUT + 2)

        self._session.close()

        log.info("TripUpdates polling stopped")

    # ---------------------------------------------------------
    # Lookup
    # ---------------------------------------------------------

    def lookup(
            self,
            trip_id: str,
            service_date: str,
            stop_sequence: int,
            stop_id: str
    ) -> dict | None:

        date_key = self._date_key(service_date)

        with self._lock:

            keys = (
                (trip_id, date_key, "seq", stop_sequence),
                (trip_id, date_key, "stop", stop_id),
                (trip_id, None, "seq", stop_sequence),
                (trip_id, None, "stop", stop_id),
                (trip_id, date_key, "trip"),
                (trip_id, None, "trip")
            )

            for key in keys:

                value = self._updates.get(key)

                if value is not None:
                    return dict(value)

        return None

    # ---------------------------------------------------------
    # Monitoring
    # ---------------------------------------------------------

    def status(self) -> dict:

        now = time.time()

        with self._lock:
            age = (
                int(now - self._last_success)
                if self._last_success
                else None
            )

            changed_age = (
                int(now - self._last_changed)
                if self._last_changed
                else None
            )

            return {
                "enabled": gtfs_realtime_pb2 is not None,
                "feed_url": FEED_URL,

                "poll_interval_seconds": POLL_SECONDS,

                "trip_updates": self._entity_count,
                "cached_keys": len(self._updates),

                "last_success_age_seconds": age,
                "last_changed_age_seconds": changed_age,

                "last_status_code": self._last_status_code,

                "refresh_count": self._refresh_count,
                "unchanged_count": self._unchanged_count,
                "failed_count": self._failed_count,

                "download_bytes": self._download_bytes,

                "etag": self._etag,
                "last_modified": self._last_modified,

                "last_error": self._last_error
            }


# Shared application-wide cache.
trip_updates = TripUpdateCache()
