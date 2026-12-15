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
    "OVapi-Departure-Board/1.0 (personal project; contact: configure-OVAPI_USER_AGENT)",
)
POLL_SECONDS = max(60, int(os.getenv("OVAPI_TRIP_UPDATES_INTERVAL", "60")))
log = logging.getLogger("ovapi.realtime")

try:
    from google.transit import gtfs_realtime_pb2
except ImportError:  # Keep the scheduled API usable if dependency hasn't been installed yet.
    gtfs_realtime_pb2 = None


class TripUpdateCache:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._updates: dict[tuple, dict[str, Any]] = {}
        self._etag: str | None = None
        self._last_modified: str | None = None
        self._last_success: float | None = None
        self._last_error: str | None = None
        self._entity_count = 0
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._session = requests.Session()
        self._session.headers.update({"User-Agent": USER_AGENT, "Accept-Encoding": "gzip"})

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

    def _parse(self, payload: bytes) -> tuple[dict, int]:
        if gtfs_realtime_pb2 is None:
            raise RuntimeError("Missing dependency: install gtfs-realtime-bindings")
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
            cancelled = relationship == 3  # GTFS-RT CANCELED
            entities += 1
            trip_meta = {"trip_id": trip_id, "start_date": start_date,
                         "cancelled": cancelled, "schedule_relationship": relationship}
            # Keep trip-level cancellations even if no stop updates are present.
            updates[(trip_id, start_date, "trip")] = trip_meta
            propagated_delay = None
            stop_updates = sorted(tu.stop_time_update, key=lambda x: (x.stop_sequence if x.HasField("stop_sequence") else 2**31))
            for stu in stop_updates:
                seq = int(stu.stop_sequence) if stu.HasField("stop_sequence") else None
                stop_id = stu.stop_id or None
                status = int(stu.schedule_relationship)
                if status == 2:  # NO_DATA resets delay propagation
                    propagated_delay = None
                event = stu.departure if stu.HasField("departure") and (stu.departure.HasField("time") or stu.departure.HasField("delay")) else stu.arrival if stu.HasField("arrival") else None
                expected_epoch = int(event.time) if event is not None and event.HasField("time") else None
                delay = int(event.delay) if event is not None and event.HasField("delay") else None
                if delay is not None:
                    propagated_delay = delay
                elif expected_epoch is None and propagated_delay is not None and status != 2:
                    delay = propagated_delay
                item = {**trip_meta, "stop_sequence": seq, "stop_id": stop_id,
                        "skipped": status == 1, "no_data": status == 2,
                        "expected_epoch": expected_epoch, "delay_seconds": delay}
                if seq is not None:
                    updates[(trip_id, start_date, "seq", seq)] = item
                    # Fallback for feeds where the trip start_date is omitted.
                    updates.setdefault((trip_id, None, "seq", seq), item)
                if stop_id:
                    updates[(trip_id, start_date, "stop", stop_id)] = item
                    updates.setdefault((trip_id, None, "stop", stop_id), item)
        return updates, entities

    def refresh(self) -> None:
        if gtfs_realtime_pb2 is None:
            raise RuntimeError("Missing dependency: pip install gtfs-realtime-bindings")
        headers = {}
        if self._etag:
            headers["If-None-Match"] = self._etag
        if self._last_modified:
            headers["If-Modified-Since"] = self._last_modified
        response = self._session.get(FEED_URL, headers=headers, timeout=(10, 30))
        if response.status_code == 304:
            with self._lock:
                self._last_success = time.time()
                self._last_error = None
            return
        response.raise_for_status()
        updates, entity_count = self._parse(response.content)
        with self._lock:
            self._updates = updates
            self._entity_count = entity_count
            self._etag = response.headers.get("ETag", self._etag)
            self._last_modified = response.headers.get("Last-Modified", self._last_modified)
            self._last_success = time.time()
            self._last_error = None
        log.info("Loaded %d TripUpdate entities (%d cached stop/trip keys)", entity_count, len(updates))

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.refresh()
            except Exception as exc:
                with self._lock:
                    self._last_error = str(exc)
                log.exception("TripUpdates refresh failed; retaining last successful cache")
            self._stop.wait(POLL_SECONDS)

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="ovapi-tripupdates", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2)
        self._session.close()

    def lookup(self, trip_id: str, service_date: str, stop_sequence: int, stop_id: str) -> dict | None:
        date_key = self._date_key(service_date)
        with self._lock:
            for key in (
                (trip_id, date_key, "seq", stop_sequence),
                (trip_id, date_key, "stop", stop_id),
                (trip_id, None, "seq", stop_sequence),
                (trip_id, None, "stop", stop_id),
                (trip_id, date_key, "trip"),
                (trip_id, None, "trip"),
            ):
                value = self._updates.get(key)
                if value is not None:
                    return dict(value)
        return None

    def status(self) -> dict:
        with self._lock:
            age = int(time.time() - self._last_success) if self._last_success else None
            return {"enabled": gtfs_realtime_pb2 is not None, "feed_url": FEED_URL,
                    "poll_interval_seconds": POLL_SECONDS, "trip_updates": self._entity_count,
                    "last_success_age_seconds": age, "last_error": self._last_error}


trip_updates = TripUpdateCache()
