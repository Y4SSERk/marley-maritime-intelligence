"""Shared live feed behind /ws/live: one database poll for every connected map.

Every `poll_interval_s` the feed reads the vessels whose position, ETA prediction or static data changed,
keeps the latest state of every live vessel in memory and pushes the changes to each subscriber.
New subscribers get their snapshot from memory, so a page load costs no query.

Kafka Connect commits rows a little after their timestamps, so each poll looks back `overlap_s`
further than the previous one; rows already sent (same change key) are skipped.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any

from .db import Row
from .queries import is_under_way
from .schemas import VesselSummary

log = logging.getLogger(__name__)

# fetch(changed_since) -> rows; changed_since None means every live vessel.
Fetch = Callable[[datetime | None], Awaitable[list[Row]]]
Vessel = dict[str, Any]


def _change_key(row: Row) -> tuple[Any, ...]:
    return row["received_at"], row.get("predicted_at"), row.get("static_updated_at")


@dataclass(eq=False)
class Subscriber:
    """One WebSocket client: its filter, the vessels it currently shows and its outgoing queue."""

    bbox: tuple[float, float, float, float] | None = None
    under_way: bool = False
    queue_size: int = 30
    visible: set[int] = field(default_factory=set)
    queue: asyncio.Queue[str] = field(init=False)

    def __post_init__(self) -> None:
        self.queue = asyncio.Queue(maxsize=self.queue_size)

    @property
    def filtered(self) -> bool:
        return self.bbox is not None or self.under_way

    def accepts(self, vessel: Vessel) -> bool:
        if self.under_way and not is_under_way(vessel):
            return False
        if self.bbox:
            min_lon, min_lat, max_lon, max_lat = self.bbox
            return min_lon <= vessel["lon"] <= max_lon and min_lat <= vessel["lat"] <= max_lat
        return True

    def push(self, message: str, snapshot: Callable[[], str]) -> None:
        """Queue a message. A client too slow to keep up loses its backlog and gets a fresh snapshot."""
        try:
            self.queue.put_nowait(message)
        except asyncio.QueueFull:
            log.warning("Live client fell behind; resending a snapshot")
            while not self.queue.empty():
                self.queue.get_nowait()
            self.queue.put_nowait(snapshot())


class LiveFeed:
    def __init__(self, fetch: Fetch, *, poll_interval_s: float, max_age_min: int, overlap_s: float = 30.0) -> None:
        self._fetch = fetch
        self._interval = poll_interval_s
        self._max_age = timedelta(minutes=max_age_min)
        self._overlap = timedelta(seconds=overlap_s)
        self._subscribers: set[Subscriber] = set()
        self._joining = 0  # subscribers waiting for the first poll
        self._vessels: dict[int, Vessel] = {}  # mmsi -> VesselSummary as JSON-ready dict
        self._keys: dict[int, tuple[Any, ...]] = {}  # mmsi -> change key last seen
        self._ts: dict[int, datetime] = {}  # mmsi -> position timestamp, for expiry
        self._watermark: datetime | None = None
        self._ready = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    @property
    def subscriber_count(self) -> int:
        return len(self._subscribers)

    async def subscribe(self, subscriber: Subscriber) -> None:
        """Register a client and queue its snapshot. Starts polling if it is the first client."""
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run(), name="live-feed")
        self._joining += 1
        try:
            await self._ready.wait()
        finally:
            self._joining -= 1
        # No await from here on: no poll can slip in between the snapshot and the registration.
        subscriber.queue.put_nowait(self._snapshot(subscriber))
        self._subscribers.add(subscriber)

    async def unsubscribe(self, subscriber: Subscriber) -> None:
        self._subscribers.discard(subscriber)
        if not self._subscribers and not self._joining:
            await self.stop()  # nobody watching: stop querying the database

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        # State goes stale while nobody polls; the next subscriber starts from a fresh snapshot.
        self._vessels.clear()
        self._keys.clear()
        self._ts.clear()
        self._watermark = None
        self._ready.clear()

    async def poll_once(self) -> None:
        polled_at = datetime.now(UTC)
        since = self._watermark - self._overlap if self._watermark else None
        rows = await self._fetch(since)
        self._watermark = polled_at

        changed: list[Vessel] = []
        for row in rows:
            key = _change_key(row)
            if self._keys.get(row["mmsi"]) == key:
                continue
            self._keys[row["mmsi"]] = key
            vessel = VesselSummary.model_validate(row).model_dump(mode="json")
            self._vessels[row["mmsi"]] = vessel
            self._ts[row["mmsi"]] = row["ts"]
            changed.append(vessel)

        removed = self._expire(polled_at)
        if self._ready.is_set():
            self._broadcast(changed, removed)
        self._ready.set()

    async def _run(self) -> None:
        while True:
            try:
                await self.poll_once()
            except Exception:  # the database may be restarting: keep the sockets open and retry
                log.warning("Live feed poll failed; retrying", exc_info=True)
            await asyncio.sleep(self._interval)

    def _expire(self, now: datetime) -> list[int]:
        cutoff = now - self._max_age
        old = [mmsi for mmsi, ts in self._ts.items() if ts < cutoff]
        for mmsi in old:
            del self._vessels[mmsi], self._keys[mmsi], self._ts[mmsi]
        return old

    def _snapshot(self, subscriber: Subscriber) -> str:
        vessels = [v for v in self._vessels.values() if subscriber.accepts(v)]
        subscriber.visible = {v["mmsi"] for v in vessels}
        return json.dumps({"type": "snapshot", "vessels": vessels})

    def _broadcast(self, changed: list[Vessel], removed: list[int]) -> None:
        if not changed and not removed:
            return
        shared: str | None = None  # the unfiltered message, encoded once for every unfiltered client
        for subscriber in self._subscribers:
            if not subscriber.filtered:
                if shared is None:
                    shared = json.dumps({"type": "update", "vessels": changed, "removed": removed})
                subscriber.visible.update(v["mmsi"] for v in changed)
                subscriber.visible.difference_update(removed)
                message = shared
            else:
                vessels, gone = [], [m for m in removed if m in subscriber.visible]
                for vessel in changed:
                    if subscriber.accepts(vessel):
                        vessels.append(vessel)
                        subscriber.visible.add(vessel["mmsi"])
                    elif vessel["mmsi"] in subscriber.visible:  # left the client's box or stopped
                        gone.append(vessel["mmsi"])
                subscriber.visible.difference_update(gone)
                if not vessels and not gone:
                    continue
                message = json.dumps({"type": "update", "vessels": vessels, "removed": gone})
            subscriber.push(message, partial(self._snapshot, subscriber))
