"""End-to-end test of the speed and serving layers against a running stack.

    docker compose --profile core up -d      # wait until live AIS flows (about a minute)
    python -m pytest tests/e2e -v            # needs httpx, websockets, pytest (services/api/requirements-dev.txt)

Checks the path Open Waters -> producer -> Kafka -> Kafka Connect -> PostgreSQL -> API -> browser:
live positions reach a WebSocket client within seconds, REST and the live feed agree, and the web app is served.
Skipped when the API is not reachable. MARLEY_API_URL overrides http://localhost:8000.
"""

from __future__ import annotations

import json
import os
import time
from datetime import UTC, datetime

import httpx
import pytest
from websockets.sync.client import connect

API = os.environ.get("MARLEY_API_URL", "http://localhost:8000").rstrip("/")
WS = API.replace("http", "ws", 1) + "/ws/live"
MAX_LATENCY_S = 10.0  # spec O2: a new position updates the map within seconds


def _reachable() -> bool:
    try:
        return httpx.get(f"{API}/health", timeout=3).status_code == 200
    except httpx.HTTPError:
        return False


pytestmark = pytest.mark.skipif(not _reachable(), reason=f"MARLEY API not reachable at {API}")


@pytest.fixture(scope="module")
def client():
    with httpx.Client(base_url=API, timeout=10) as c:
        yield c


@pytest.fixture(scope="module")
def live_session() -> dict:
    """Snapshot plus 20 s of updates from /ws/live."""
    updates: list[tuple[float, dict]] = []
    with connect(WS, open_timeout=10) as socket:
        snapshot = json.loads(socket.recv(timeout=15))
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            try:
                message = json.loads(socket.recv(timeout=max(0.1, deadline - time.monotonic())))
            except TimeoutError:
                break
            updates.append((time.time(), message))
    return {"snapshot": snapshot, "updates": updates}


def test_health(client: httpx.Client) -> None:
    assert client.get("/health").json() == {"status": "ok", "database": "up"}


def test_web_app_is_served(client: httpx.Client) -> None:
    page = client.get("/")
    assert page.status_code == 200 and '<div id="root">' in page.text
    assert page.headers["cache-control"] == "no-cache"
    script = next(part.split('"')[0] for part in page.text.split('src="')[1:] if part.startswith("/assets/"))
    asset = client.get(script, headers={"Accept-Encoding": "gzip"})
    assert asset.status_code == 200
    assert "immutable" in asset.headers["cache-control"] and asset.headers.get("content-encoding") == "gzip"


def test_snapshot_has_live_vessels(live_session: dict) -> None:
    snapshot = live_session["snapshot"]
    assert snapshot["type"] == "snapshot"
    assert snapshot["vessels"], "no live vessels: is the ais-producer streaming?"
    vessel = snapshot["vessels"][0]
    assert {"mmsi", "lat", "lon", "ts", "eta_predicted", "ais_eta"} <= vessel.keys()


def test_updates_arrive_within_seconds(live_session: dict) -> None:
    updates = [m for _, m in live_session["updates"] if m["type"] == "update"]
    assert updates, "no update in 20 s"
    assert all({"vessels", "removed"} <= m.keys() for m in updates)
    # Latency of new positions: producer receive time -> message in this client.
    latencies = sorted(
        received - datetime.fromisoformat(v["received_at"]).timestamp()
        for received, m in live_session["updates"]
        for v in m.get("vessels", [])
    )
    assert latencies, "updates carried no vessels"
    fastest_half = latencies[: max(1, len(latencies) // 2)]
    assert fastest_half[-1] < MAX_LATENCY_S, f"median position latency {fastest_half[-1]:.1f} s"


def test_rest_and_live_feed_agree(client: httpx.Client, live_session: dict) -> None:
    rest = client.get("/vessels", params={"limit": 10_000}).json()
    live = len(live_session["snapshot"]["vessels"])
    # The feed is up to one poll behind and vessels keep arriving: allow a small difference.
    assert abs(len(rest) - live) <= max(25, 0.05 * live)


def test_vessel_detail_and_track(client: httpx.Client, live_session: dict) -> None:
    mmsi = live_session["snapshot"]["vessels"][0]["mmsi"]
    detail = client.get(f"/vessels/{mmsi}")
    assert detail.status_code == 200 and detail.json()["mmsi"] == mmsi
    track = client.get(f"/vessels/{mmsi}/track", params={"hours": 6})
    assert track.status_code == 200 and isinstance(track.json(), list)


def test_ports_reference_loaded(client: httpx.Client) -> None:
    ports = client.get("/ports").json()
    if not ports:
        pytest.skip("ref.ports is empty: trigger the reference_kystinfo DAG once")
    arrivals = client.get(f"/ports/{ports[0]['port_id']}/arrivals")
    assert arrivals.status_code == 200 and {"expected", "recent"} <= arrivals.json().keys()


def test_agent_endpoint_answers(client: httpx.Client) -> None:
    response = client.post("/agent/chat", json={"message": "Which vessels are expected in Bergen?"}, timeout=120)
    assert response.status_code in (200, 501)  # 501 until the LangGraph agent is plugged in
    if response.status_code == 200:
        assert response.json()["answer"]


def test_live_feed_keeps_up_with_many_clients() -> None:
    """Ten maps at once share one database poll; each gets a snapshot fast."""
    sockets = [connect(WS, open_timeout=10) for _ in range(10)]
    try:
        started = time.monotonic()
        sizes = [len(json.loads(s.recv(timeout=15))["vessels"]) for s in sockets]
        assert time.monotonic() - started < 5
        assert min(sizes) > 0 and max(sizes) - min(sizes) <= max(25, 0.05 * max(sizes))
    finally:
        for s in sockets:
            s.close()
