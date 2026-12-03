"""Routing and validation tests that need no database."""

import pytest
from fastapi.testclient import TestClient

from app.main import app


@pytest.fixture()
def client():
    with TestClient(app) as test_client:
        yield test_client


def test_routes_are_registered(client: TestClient) -> None:
    paths = set(client.get("/openapi.json").json()["paths"])
    assert {
        "/health",
        "/vessels",
        "/vessels/{mmsi}",
        "/vessels/{mmsi}/track",
        "/vessels/{mmsi}/eta",
        "/vessels/{mmsi}/weather",
        "/ports",
        "/ports/{port}/arrivals",
        "/weather/latest",
        "/agent/chat",
    } <= paths


def test_invalid_bbox_is_rejected(client: TestClient) -> None:
    assert client.get("/vessels", params={"bbox": "1,2,3"}).status_code == 422


def test_invalid_mmsi_is_rejected(client: TestClient) -> None:
    assert client.get("/vessels/123").status_code == 422


def test_agent_not_implemented_yet(client: TestClient) -> None:
    assert client.post("/agent/chat", json={"message": "Where is MMSI 257000000?"}).status_code == 501
