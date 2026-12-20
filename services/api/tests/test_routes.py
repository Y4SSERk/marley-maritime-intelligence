"""Every REST route end to end through FastAPI, with a fake connection pool instead of PostgreSQL.

FakePool answers each query from the first table it names (FROM / JOIN order), so a test states the rows
of the tables a route reads and checks the response: status, shape, and the parameters the SQL received.
"""

from __future__ import annotations

import re
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.db import get_pool
from app.main import app
from app.routers import traffic

NOW = datetime.now(UTC)
MMSI = 257_123_456
BERGEN = {"port_id": "NOBGO", "name": "Bergen", "lat": 60.39, "lon": 5.32, "radius_nm": 2.0, "aliases": ["BERGEN"]}
POSITION = {"mmsi": MMSI, "ts": NOW, "lat": 60.0, "lon": 5.0, "sog": 12.0, "cog": 45.0, "heading": 44,
            "nav_status": 0, "received_at": NOW}  # fmt: skip
STATIC = {"imo": 9_000_001, "call_sign": "LABC", "name": "NORDLYS", "ship_type": 70, "length": 120.0,
          "beam": 20.0, "draught": 6.0, "destination": "BERGEN", "ais_eta": NOW + timedelta(hours=3),
          "updated_at": NOW}  # fmt: skip
PREDICTION = {"mmsi": MMSI, "predicted_at": NOW, "destination_port_id": "NOBGO",
              "eta_predicted": NOW + timedelta(hours=2), "minutes_remaining": 120.0,
              "ais_eta": NOW + timedelta(hours=3), "ais_eta_minus_predicted_min": 60.0,
              "model_name": "marley-eta", "model_version": "6", "factors": {"Distance left": 80.0}}  # fmt: skip
WEATHER = [
    {"station_id": "SN50540", "lat": 60.38, "lon": 5.33, "element": "wind_speed", "value": 7.5, "unit": "m/s",
     "observed_at": NOW},
    {"station_id": "SN50540", "lat": 60.38, "lon": 5.33, "element": "air_temperature", "value": 4.0, "unit": "degC",
     "observed_at": NOW},
    {"station_id": "SN90450", "lat": 69.65, "lon": 18.94, "element": "wind_speed", "value": 3.0, "unit": "m/s",
     "observed_at": NOW},
]  # fmt: skip

_TABLE = re.compile(r"\b(?:FROM|JOIN)\s+([a-z_]+\.[a-z_]+)", re.IGNORECASE)


class FakePool:
    def __init__(self, tables: dict[str, list[dict[str, Any]]]) -> None:
        self.tables = tables
        self.queries: list[tuple[str, dict[str, Any] | None]] = []

    @asynccontextmanager
    async def connection(self, timeout: float | None = None):
        yield self

    async def execute(self, query: str, params: dict[str, Any] | None = None) -> FakeCursor:
        self.queries.append((query, params))
        names = _TABLE.findall(query)
        rows = self.tables.get(names[0], []) if names else [{}]
        return FakeCursor(rows)


class FakeCursor:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    async def fetchall(self) -> list[dict[str, Any]]:
        return list(self.rows)

    async def fetchone(self) -> dict[str, Any] | None:
        return self.rows[0] if self.rows else None


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()


def use(tables: dict[str, list[dict[str, Any]]]) -> FakePool:
    pool = FakePool(tables)
    app.dependency_overrides[get_pool] = lambda: pool
    return pool


def test_vessel_list_passes_the_bounding_box_and_live_window(client: TestClient) -> None:
    pool = use({"serving.vessel_latest": [{**POSITION, **STATIC, **PREDICTION}]})
    response = client.get("/vessels", params={"bbox": "4,58,8,62", "under_way": "true", "limit": 10})
    assert response.status_code == 200
    [vessel] = response.json()
    assert vessel["mmsi"] == MMSI and vessel["name"] == "NORDLYS" and vessel["minutes_remaining"] == 120.0
    query, params = pool.queries[-1]
    assert params == {"max_age": 30, "limit": 10, "min_lon": 4.0, "min_lat": 58.0, "max_lon": 8.0, "max_lat": 62.0}
    assert "nav_status NOT IN (1, 5, 6)" in query  # under_way filter


def test_vessel_search_treats_like_wildcards_as_text(client: TestClient) -> None:
    pool = use({"serving.vessel_static": [{"mmsi": MMSI, "name": "NORDLYS", "ship_type": 70,
                                            "destination": "BERGEN", "last_seen": NOW}]})  # fmt: skip
    response = client.get("/vessels/search", params={"q": " nord%_ "})
    assert response.status_code == 200 and response.json()[0]["name"] == "NORDLYS"
    assert pool.queries[-1][1] == {"p": "%NORD%", "limit": 10}


def test_vessel_detail_combines_position_static_and_prediction(client: TestClient) -> None:
    use({"serving.vessel_latest": [POSITION], "serving.vessel_static": [STATIC],
         "serving.eta_predictions": [PREDICTION]})  # fmt: skip
    body = client.get(f"/vessels/{MMSI}").json()
    assert body["position"]["sog"] == 12.0
    assert body["static"]["name"] == "NORDLYS"
    assert body["prediction"]["factors"] == {"Distance left": 80.0}


def test_unknown_vessel_is_404(client: TestClient) -> None:
    use({})
    response = client.get(f"/vessels/{MMSI}")
    assert response.status_code == 404 and str(MMSI) in response.json()["detail"]


def test_vessel_track_and_eta(client: TestClient) -> None:
    pool = use({"serving.ais_positions": [{"ts": NOW, "lat": 60.0, "lon": 5.0, "sog": 12.0, "cog": 45.0}],
                "serving.eta_predictions": [PREDICTION]})  # fmt: skip
    assert client.get(f"/vessels/{MMSI}/track", params={"hours": 12}).json()[0]["lat"] == 60.0
    assert pool.queries[-1][1] == {"mmsi": MMSI, "hours": 12}
    assert client.get(f"/vessels/{MMSI}/eta").json()["minutes_remaining"] == 120.0
    assert client.get(f"/vessels/{MMSI}/track", params={"hours": 73}).status_code == 422


def test_eta_is_404_before_the_first_prediction(client: TestClient) -> None:
    use({})
    assert client.get(f"/vessels/{MMSI}/eta").status_code == 404


def test_weather_on_route_keeps_stations_near_the_line_to_port(client: TestClient) -> None:
    use({"serving.vessel_latest": [{"lat": 60.0, "lon": 5.0, "destination_port_id": "NOBGO",
                                    "destination": "BERGEN"}],
         "ref.ports": [BERGEN], "serving.weather_latest": WEATHER})  # fmt: skip
    body = client.get(f"/vessels/{MMSI}/weather").json()
    assert body["destination_port_id"] == "NOBGO"
    assert [s["station_id"] for s in body["stations"]] == ["SN50540"]  # Tromsø is far off the route
    assert {o["element"] for o in body["stations"][0]["observations"]} == {"wind_speed", "air_temperature"}


def test_weather_on_route_needs_a_known_destination(client: TestClient) -> None:
    use({"serving.vessel_latest": [{"lat": 60.0, "lon": 5.0, "destination_port_id": None, "destination": "SEA"}]})
    assert client.get(f"/vessels/{MMSI}/weather").status_code == 404


def test_ports_and_arrivals(client: TestClient) -> None:
    expected = {"mmsi": MMSI, "name": "NORDLYS", "eta_predicted": NOW + timedelta(hours=2),
                "minutes_remaining": 120.0, "ais_eta": None, "predicted_at": NOW}  # fmt: skip
    pool = use({"ref.ports": [BERGEN], "serving.eta_predictions": [expected],
                "serving.port_arrivals": [{"mmsi": 257_000_001, "name": "FJORD", "arrived_at": NOW}]})  # fmt: skip
    assert client.get("/ports").json()[0]["port_id"] == "NOBGO"
    body = client.get("/ports/bergen/arrivals", params={"hours_ahead": 6}).json()
    assert body["port"]["name"] == "Bergen"
    assert body["expected"][0]["mmsi"] == MMSI and body["recent"][0]["name"] == "FJORD"
    assert pool.queries[-1][1] == {"port_id": "NOBGO", "ahead": 6, "back": 24}


def test_unknown_port_is_404(client: TestClient) -> None:
    use({})
    assert client.get("/ports/atlantis/arrivals").status_code == 404


def test_latest_weather_filters_by_radius_closest_first(client: TestClient) -> None:
    use({"serving.weather_latest": WEATHER})
    stations = client.get("/weather/latest", params={"lat": 60.4, "lon": 5.3, "radius_km": 50}).json()
    assert [s["station_id"] for s in stations] == ["SN50540"]
    assert stations[0]["distance_km"] < 5
    assert len(client.get("/weather/stations").json()) == 2


def test_traffic_density_builds_the_grid_and_caches_it(client: TestClient) -> None:
    traffic._cache.clear()
    pool = use({"serving.ais_positions": [{"x": 125, "y": 3000, "vessels": 4}, {"x": 126, "y": 3000, "vessels": 9}]})
    body = client.get("/traffic/density", params={"hours": 6}).json()
    assert body["max_vessels"] == 9 and len(body["cells"]) == 2
    assert body["cells"][0] == [5.02, 60.01, 4]
    client.get("/traffic/density", params={"hours": 6})
    assert len(pool.queries) == 1  # second request served from the cache
    traffic._cache.clear()


def test_health_reports_the_database(client: TestClient) -> None:
    assert client.get("/health").status_code in (200, 503)  # real pool: up or down, never a crash


def test_responses_carry_security_headers(client: TestClient) -> None:
    use({"ref.ports": [BERGEN]})
    headers = client.get("/ports").headers
    assert headers["x-content-type-options"] == "nosniff"
    assert headers["x-frame-options"] == "DENY"
    assert "strict-origin" in headers["referrer-policy"]


def test_live_websocket_sends_a_filtered_snapshot(client: TestClient) -> None:
    from app.live import LiveFeed

    inside = {**POSITION, "mmsi": MMSI, "lon": 5.0, "lat": 60.0}
    outside = {**POSITION, "mmsi": 257_000_002, "lon": 15.0, "lat": 68.0}

    async def fetch(_since):
        return [inside, outside]

    client.app.state.live = LiveFeed(fetch, poll_interval_s=0.05, max_age_min=30)
    with client.websocket_connect("/ws/live?bbox=4,58,8,62") as websocket:
        message = websocket.receive_json()
    assert message["type"] == "snapshot"
    assert [v["mmsi"] for v in message["vessels"]] == [MMSI]


def test_live_websocket_rejects_a_bad_bbox(client: TestClient) -> None:
    from starlette.websockets import WebSocketDisconnect

    with pytest.raises(WebSocketDisconnect) as closed, client.websocket_connect("/ws/live?bbox=1,2") as websocket:
        websocket.receive_json()
    assert closed.value.code == 1008
