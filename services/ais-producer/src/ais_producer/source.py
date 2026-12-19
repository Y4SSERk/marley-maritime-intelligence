"""Event reader for the Open Waters live AIS WebSocket (https://openwaters.io/api/), with automatic reconnect.

Open Waters merges several feeds, including Kystverket's open data via BarentsWatch (NLOD 2.0).
Each event carries the original NMEA sentence(s), so decoding stays in pyais (see normalize.py).

Several streams (one WebSocket subscription each) run in background threads and feed one queue, so the
Kafka side stays single-threaded.
"""

from __future__ import annotations

import json
import logging
import queue
import threading
import time
from collections.abc import Callable, Iterator
from typing import Any

from websockets.exceptions import WebSocketException
from websockets.sync.client import connect

log = logging.getLogger(__name__)

MAX_BACKOFF_S = 60.0
QUEUE_SIZE = 20_000  # a full queue blocks the readers; Open Waters then closes a lagging stream ("client too slow")

BBox = tuple[float, float, float, float]  # min_lat, min_lon, max_lat, max_lon
StreamEvent = tuple[str, dict[str, Any]]  # (stream name, Open Waters event frame)


def subscribe_frame(bboxes: list[BBox]) -> str:
    return json.dumps({"type": "subscribe", "bbox": [list(box) for box in bboxes]})


def read_events(
    url: str,
    bboxes: list[BBox],
    user_agent: str,
    token: str | None,
    timeout_s: float,
    name: str = "stream",
    on_welcome: Callable[[dict[str, Any]], None] | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield AIS events forever; reconnect with exponential backoff on any connection error.

    A read timeout counts as a dead connection: the subscribed area normally carries several events per second.
    """
    headers = {"Authorization": f"Bearer {token}"} if token else None
    backoff = 1.0
    while True:
        try:
            with connect(
                url,
                additional_headers=headers,
                user_agent_header=user_agent,
                open_timeout=timeout_s,
                max_size=2**20,
            ) as ws:
                ws.send(subscribe_frame(bboxes))
                log.info("[%s] connected to %s, subscribed to %s", name, url, bboxes)
                backoff = 1.0
                while True:
                    frame = json.loads(ws.recv(timeout=timeout_s))
                    kind = frame.get("type")
                    if kind == "event":
                        yield frame
                    elif kind == "welcome":
                        log.info("[%s] Open Waters role=%s limits=%s", name, frame.get("role"), frame.get("limits"))
                        if on_welcome is not None:
                            on_welcome(frame)
                    elif kind == "error":
                        log.error("[%s] Open Waters error: %s", name, frame)
        except (OSError, TimeoutError, WebSocketException, ValueError) as exc:
            log.warning("[%s] AIS stream error: %s", name, exc)
        log.info("[%s] reconnecting in %.0f s", name, backoff)
        time.sleep(backoff)
        backoff = min(backoff * 2, MAX_BACKOFF_S)


class StreamSet:
    """Runs one reader thread per stream; events from all of them arrive on ``self.events``."""

    def __init__(
        self,
        url: str,
        streams: list[list[BBox]],
        user_agent: str,
        token: str | None,
        timeout_s: float,
    ) -> None:
        self.events: queue.Queue[StreamEvent] = queue.Queue(maxsize=QUEUE_SIZE)
        self.names = [f"stream{i}" for i in range(1, len(streams) + 1)]
        self.rate_limits: dict[str, float] = {}  # stream name -> messages/s cap from the welcome frame
        self._args = (url, user_agent, token, timeout_s)
        self._streams = dict(zip(self.names, streams, strict=True))

    def start(self) -> None:
        for name, bboxes in self._streams.items():
            threading.Thread(target=self._run, args=(name, bboxes), name=f"ais-{name}", daemon=True).start()

    def _run(self, name: str, bboxes: list[BBox]) -> None:
        url, user_agent, token, timeout_s = self._args

        def remember_limits(frame: dict[str, Any]) -> None:
            rate = (frame.get("limits") or {}).get("rate")
            if isinstance(rate, int | float) and rate > 0:
                self.rate_limits[name] = float(rate)

        while True:  # read_events only returns on a bug; keep the stream alive anyway
            try:
                for event in read_events(url, bboxes, user_agent, token, timeout_s, name, remember_limits):
                    self.events.put((name, event))
            except Exception:
                log.exception("[%s] reader crashed, restarting in %.0f s", name, MAX_BACKOFF_S)
                time.sleep(MAX_BACKOFF_S)
