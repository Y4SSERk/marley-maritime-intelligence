"""Routing and validation tests that need no database."""

import pytest
from fastapi.testclient import TestClient

from app.main import app


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client


def test_routes_are_registered(client: TestClient) -> None:
    paths = set(client.get("/openapi.json").json()["paths"])
    assert {
        "/health",
        "/vessels",
        "/vessels/search",
        "/vessels/{mmsi}",
        "/vessels/{mmsi}/track",
        "/vessels/{mmsi}/eta",
        "/vessels/{mmsi}/weather",
        "/ports",
        "/ports/{port}/arrivals",
        "/weather/latest",
        "/traffic/density",
        "/agent/chat",
    } <= paths


def test_invalid_bbox_is_rejected(client: TestClient) -> None:
    assert client.get("/vessels", params={"bbox": "1,2,3"}).status_code == 422


def test_invalid_mmsi_is_rejected(client: TestClient) -> None:
    assert client.get("/vessels/123").status_code == 422


def test_density_window_is_bounded(client: TestClient) -> None:
    # Serving keeps 3 days of positions.
    assert client.get("/traffic/density", params={"hours": 0}).status_code == 422
    assert client.get("/traffic/density", params={"hours": 73}).status_code == 422


def test_vessel_search_needs_two_characters(client: TestClient) -> None:
    assert client.get("/vessels/search", params={"q": "a"}).status_code == 422


def test_agent_answers_503_when_ollama_is_down(client: TestClient) -> None:
    state = client.app.state
    state.settings = state.settings.model_copy(update={"ollama_url": "http://127.0.0.1:9"})
    state.agent = None
    response = client.post("/agent/chat", json={"message": "Tell me something interesting"})
    assert response.status_code == 503
    assert "ai profile" in response.json()["detail"]
