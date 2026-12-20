"""Abuse limits and browser security headers.

The API serves public AIS data to the bundled web app, so reads need no credentials. The assistant is the
one costly endpoint (a local LLM call per question), so it gets two limits:

  RateLimiter      token bucket per client address: AGENT_RATE_PER_MIN questions a minute, short bursts allowed
  agent_slots      at most AGENT_MAX_CONCURRENT questions answered at once; the rest get 503 at once,
                   instead of queuing behind a CPU-bound model on a 16 GB laptop

Both are in-process, which matches the single uvicorn worker in docker-compose.yml.
"""

from __future__ import annotations

import math
import time
from collections import OrderedDict
from collections.abc import Callable

from starlette.types import ASGIApp, Message, Receive, Scope, Send

SECURITY_HEADERS = {
    b"x-content-type-options": b"nosniff",
    b"x-frame-options": b"DENY",
    b"referrer-policy": b"strict-origin-when-cross-origin",
    b"permissions-policy": b"camera=(), microphone=(), geolocation=()",
}


class SecurityHeaders:
    """Adds SECURITY_HEADERS to every HTTP response (pure ASGI: the WebSocket feed is untouched)."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def send_with_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                present = {name.lower() for name, _ in message.get("headers", [])}
                extra = [(k, v) for k, v in SECURITY_HEADERS.items() if k not in present]
                message["headers"] = [*message.get("headers", []), *extra]
            await send(message)

        await self.app(scope, receive, send_with_headers)


class RateLimiter:
    """Token bucket per key: ``rate_per_min`` tokens a minute, at most ``burst`` saved up.

    Keys are evicted least recently used beyond ``max_keys``, so memory stays bounded whatever the traffic.
    """

    def __init__(
        self,
        rate_per_min: float,
        burst: int,
        max_keys: int = 10_000,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.rate_per_s, self.burst, self.max_keys, self.clock = rate_per_min / 60, burst, max_keys, clock
        self._buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()  # key -> (tokens, updated at)

    def acquire(self, key: str) -> float:
        """Take one token. Returns 0 when allowed, else the seconds until a token is available."""
        if self.rate_per_s <= 0:
            return 0.0  # limit turned off
        now = self.clock()
        tokens, updated = self._buckets.pop(key, (float(self.burst), now))
        tokens = min(float(self.burst), tokens + (now - updated) * self.rate_per_s)
        wait = 0.0
        if tokens >= 1:
            tokens -= 1
        else:
            wait = (1 - tokens) / self.rate_per_s
        self._buckets[key] = (tokens, now)
        while len(self._buckets) > self.max_keys:
            self._buckets.popitem(last=False)
        return wait


def retry_after(wait_s: float) -> str:
    return str(max(1, math.ceil(wait_s)))
