"""LiveFeed: snapshot, deduplicated updates, expiry and per-client filters, with a fake database."""

import asyncio
import json
from datetime import UTC, datetime, timedelta

import pytest

from app.live import LiveFeed, Subscriber

NOW = datetime.now(UTC)


def row(mmsi: int, lon: float = 5.0, lat: float = 60.0, sog: float = 10.0, age_s: float = 0, **extra) -> dict:
    ts = NOW - timedelta(seconds=age_s)
    return {"mmsi": mmsi, "ts": ts, "lat": lat, "lon": lon, "sog": sog, "received_at": ts, **extra}


class FakeDb:
    def __init__(self) -> None:
        self.rows: list[dict] = []
        self.calls: list[datetime | None] = []

    async def fetch(self, since: datetime | None) -> list[dict]:
        self.calls.append(since)
        return list(self.rows)


def drain(subscriber: Subscriber) -> list[dict]:
    messages = []
    while not subscriber.queue.empty():
        messages.append(json.loads(subscriber.queue.get_nowait()))
    return messages


@pytest.fixture
def db() -> FakeDb:
    return FakeDb()


@pytest.fixture
def feed(db: FakeDb) -> LiveFeed:
    return LiveFeed(db.fetch, poll_interval_s=3600, max_age_min=30)


async def join(feed: LiveFeed, subscriber: Subscriber) -> None:
    await asyncio.wait_for(feed.subscribe(subscriber), timeout=2)


async def test_snapshot_then_only_changes(feed: LiveFeed, db: FakeDb) -> None:
    db.rows = [row(257000001), row(257000002)]
    client = Subscriber()
    await join(feed, client)
    [snapshot] = drain(client)
    assert snapshot["type"] == "snapshot"
    assert {v["mmsi"] for v in snapshot["vessels"]} == {257000001, 257000002}

    # The overlap window returns the same rows again: nothing new, nothing sent.
    await feed.poll_once()
    assert drain(client) == []
    assert db.calls[0] is None and db.calls[1] is not None

    moved = row(257000002, lon=5.1)
    moved["received_at"] = NOW + timedelta(seconds=5)
    db.rows = [row(257000001), moved]
    await feed.poll_once()
    [update] = drain(client)
    assert update == {"type": "update", "vessels": [update["vessels"][0]], "removed": []}
    assert update["vessels"][0]["mmsi"] == 257000002 and update["vessels"][0]["lon"] == 5.1
    await feed.stop()


async def test_new_prediction_is_pushed(feed: LiveFeed, db: FakeDb) -> None:
    db.rows = [row(257000001)]
    client = Subscriber()
    await join(feed, client)
    drain(client)
    db.rows = [row(257000001, predicted_at=NOW, minutes_remaining=42.0)]
    await feed.poll_once()
    [update] = drain(client)
    assert update["vessels"][0]["minutes_remaining"] == 42.0
    await feed.stop()


async def test_stale_vessels_are_removed(feed: LiveFeed, db: FakeDb) -> None:
    elapsed = (datetime.now(UTC) - NOW).total_seconds()  # NOW is set at import; earlier tests take seconds
    db.rows = [row(257000001), row(257000002, age_s=29 * 60 + 59.5 - elapsed)]
    client = Subscriber()
    await join(feed, client)
    drain(client)
    db.rows = []
    await asyncio.sleep(1)
    await feed.poll_once()
    [update] = drain(client)
    assert update["removed"] == [257000002] and update["vessels"] == []
    await feed.stop()


async def test_filtered_client_sees_vessels_leave(feed: LiveFeed, db: FakeDb) -> None:
    db.rows = [row(257000001, lon=5.0), row(257000002, lon=20.0)]
    west = Subscriber(bbox=(4.0, 57.0, 10.0, 72.0))
    everyone = Subscriber()
    await join(feed, west)
    await join(feed, everyone)
    [snapshot] = drain(west)
    assert [v["mmsi"] for v in snapshot["vessels"]] == [257000001]
    drain(everyone)

    gone = row(257000001, lon=11.0)
    gone["received_at"] = NOW + timedelta(seconds=5)
    db.rows = [gone]
    await feed.poll_once()
    assert drain(west) == [{"type": "update", "vessels": [], "removed": [257000001]}]
    assert drain(everyone)[0]["vessels"][0]["lon"] == 11.0
    await feed.stop()


async def test_under_way_filter(feed: LiveFeed, db: FakeDb) -> None:
    db.rows = [row(257000001, sog=12.0), row(257000002, sog=0.1), row(257000003, sog=8.0, nav_status=5)]
    client = Subscriber(under_way=True)
    await join(feed, client)
    [snapshot] = drain(client)
    assert [v["mmsi"] for v in snapshot["vessels"]] == [257000001]
    await feed.stop()


async def test_slow_client_gets_a_fresh_snapshot(feed: LiveFeed, db: FakeDb) -> None:
    client = Subscriber(queue_size=2)
    db.rows = [row(257000001)]
    await join(feed, client)
    for i in range(1, 4):
        moved = row(257000001, lon=5.0 + i)
        moved["received_at"] = NOW + timedelta(seconds=i)
        db.rows = [moved]
        await feed.poll_once()
    # snapshot + update 1 fill the queue; update 2 overflows -> backlog replaced by a snapshot; update 3 follows.
    snapshot, update = drain(client)
    assert snapshot["type"] == "snapshot" and snapshot["vessels"][0]["lon"] == 7.0
    assert update["vessels"][0]["lon"] == 8.0
    await feed.stop()


async def test_polling_stops_without_clients(feed: LiveFeed, db: FakeDb) -> None:
    client = Subscriber()
    await join(feed, client)
    await feed.unsubscribe(client)
    calls = len(db.calls)
    await asyncio.sleep(0.05)
    assert len(db.calls) == calls and feed.subscriber_count == 0
