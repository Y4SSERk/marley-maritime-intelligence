"""Event reader for the Open Waters live AIS WebSocket (https://openwaters.io/api/), with automatic reconnect.

Open Waters merges several feeds, including Kystverket's open data via BarentsWatch (NLOD 2.0).
Each event carries the original NMEA sentence(s), so decoding stays in pyais (see normalize.py).
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Iterator
from typing import Any

from websockets.exceptions import WebSocketException
from websockets.sync.client import connect

log = logging.getLogger(__name__)

MAX_BACKOFF_S = 60.0

BBox = tuple[float, float, float, float]  # min_lat, min_lon, max_lat, max_lon


def subscribe_frame(bboxes: list[BBox]) -> str:
    return json.dumps({"type": "subscribe", "bbox": [list(box) for box in bboxes]})


def read_events(
    url: str,
    bboxes: list[BBox],
    user_agent: str,
    token: str | None,
    timeout_s: float,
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
                log.info("Connected to %s, subscribed to %s", url, bboxes)
                backoff = 1.0
                while True:
                    frame = json.loads(ws.recv(timeout=timeout_s))
                    kind = frame.get("type")
                    if kind == "event":
                        yield frame
                    elif kind == "welcome":
                        log.info("Open Waters role=%s limits=%s", frame.get("role"), frame.get("limits"))
                    elif kind == "error":
                        log.error("Open Waters error: %s", frame)
        except (OSError, TimeoutError, WebSocketException, ValueError) as exc:
            log.warning("AIS stream error: %s", exc)
        log.info("Reconnecting in %.0f s", backoff)
        time.sleep(backoff)
        backoff = min(backoff * 2, MAX_BACKOFF_S)
