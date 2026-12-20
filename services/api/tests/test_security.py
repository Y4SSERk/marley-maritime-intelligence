"""Abuse limits on the assistant: token bucket, 429 with Retry-After, and the concurrency cap."""

from __future__ import annotations

import asyncio

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.security import RateLimiter, retry_after


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_bucket_allows_a_burst_then_refills_at_the_rate() -> None:
    clock = Clock()
    limiter = RateLimiter(rate_per_min=6, burst=2, clock=clock)  # one token every 10 s
    assert limiter.acquire("a") == 0 and limiter.acquire("a") == 0
    assert limiter.acquire("a") == pytest.approx(10.0)
    assert limiter.acquire("b") == 0  # buckets are per client
    clock.now = 10.0
    assert limiter.acquire("a") == 0
    clock.now = 1000.0
    assert limiter.acquire("a") == 0 and limiter.acquire("a") == 0  # refill capped at the burst
    assert limiter.acquire("a") > 0


def test_zero_rate_turns_the_limit_off() -> None:
    limiter = RateLimiter(rate_per_min=0, burst=1)
    assert all(limiter.acquire("a") == 0 for _ in range(100))


def test_memory_is_bounded() -> None:
    limiter = RateLimiter(rate_per_min=60, burst=1, max_keys=3)
    for key in "abcdef":
        limiter.acquire(key)
    assert list(limiter._buckets) == ["d", "e", "f"]


def test_retry_after_is_a_whole_number_of_seconds() -> None:
    assert retry_after(0.2) == "1" and retry_after(9.1) == "10"


class InstantAgent:
    async def chat(self, message: str, conversation_id: str | None):
        return f"echo: {message}", conversation_id or "c1", []


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client


def test_chat_answers_then_returns_429_past_the_rate(client: TestClient) -> None:
    state = client.app.state
    state.agent = InstantAgent()
    state.agent_limiter = RateLimiter(rate_per_min=1, burst=2)
    ok = [client.post("/agent/chat", json={"message": "hello"}) for _ in range(2)]
    assert [r.status_code for r in ok] == [200, 200] and ok[0].json()["answer"] == "echo: hello"
    limited = client.post("/agent/chat", json={"message": "hello"})
    assert limited.status_code == 429
    assert int(limited.headers["retry-after"]) >= 1
    state.agent = None


def test_chat_is_503_when_every_slot_is_busy(client: TestClient) -> None:
    state = client.app.state
    state.agent = InstantAgent()
    state.agent_limiter = RateLimiter(rate_per_min=0, burst=1)
    state.agent_slots = asyncio.Semaphore(0)  # every slot taken
    response = client.post("/agent/chat", json={"message": "hello"})
    assert response.status_code == 503 and "busy" in response.json()["detail"]
    state.agent = None


def test_chat_rejects_an_oversized_message(client: TestClient) -> None:
    assert client.post("/agent/chat", json={"message": "x" * 2001}).status_code == 422
