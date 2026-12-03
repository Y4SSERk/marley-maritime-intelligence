"""WebSocket feed for the live map, served from the shared LiveFeed (see app/live.py)."""

from __future__ import annotations

import asyncio
import contextlib
import logging

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from ..geo import parse_bbox
from ..live import LiveFeed, Subscriber

router = APIRouter(tags=["live"])
log = logging.getLogger(__name__)


@router.websocket("/ws/live")
async def live_positions(websocket: WebSocket) -> None:
    """Messages, as JSON text:

    - `{"type": "snapshot", "vessels": [VesselSummary, ...]}` once, right after connecting;
    - `{"type": "update", "vessels": [...], "removed": [mmsi, ...]}` when vessels change. `vessels` holds the
      new state of each changed vessel; `removed` lists vessels that are no longer live (or left the filter).

    Optional query parameters: bbox=min_lon,min_lat,max_lon,max_lat and under_way=true.
    """
    feed: LiveFeed = websocket.app.state.live
    try:
        bbox_param = websocket.query_params.get("bbox")
        bbox = parse_bbox(bbox_param) if bbox_param else None
    except ValueError as exc:
        await websocket.close(code=1008, reason=str(exc))
        return
    subscriber = Subscriber(bbox=bbox, under_way=websocket.query_params.get("under_way", "").lower() == "true")

    await websocket.accept()
    sender = asyncio.create_task(_send(websocket, subscriber))
    try:
        await feed.subscribe(subscriber)
        # Clients send nothing; reading only notices a disconnect at once instead of at the next send.
        while True:
            await websocket.receive_text()
    except (WebSocketDisconnect, RuntimeError):
        log.debug("Live client disconnected")
    finally:
        sender.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await sender
        await feed.unsubscribe(subscriber)


async def _send(websocket: WebSocket, subscriber: Subscriber) -> None:
    try:
        while True:
            await websocket.send_text(await subscriber.queue.get())
    except (WebSocketDisconnect, RuntimeError):
        pass  # the receive loop sees the disconnect and cleans up
