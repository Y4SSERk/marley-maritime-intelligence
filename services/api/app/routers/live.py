"""WebSocket feed for the live map: a snapshot, then only vessels that moved since the last push."""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from ..geo import parse_bbox
from ..queries import vessel_summaries
from ..schemas import VesselSummary

router = APIRouter(tags=["live"])
log = logging.getLogger(__name__)


@router.websocket("/ws/live")
async def live_positions(websocket: WebSocket) -> None:
    """Messages: {"type": "snapshot" | "update", "vessels": [VesselSummary, ...]}.

    Optional query parameters: bbox=min_lon,min_lat,max_lon,max_lat and under_way=true.
    """
    pool = websocket.app.state.pool
    settings = websocket.app.state.settings
    try:
        bbox_param = websocket.query_params.get("bbox")
        bbox = parse_bbox(bbox_param) if bbox_param else None
    except ValueError as exc:
        await websocket.close(code=1008, reason=str(exc))
        return
    under_way = websocket.query_params.get("under_way", "false").lower() == "true"

    await websocket.accept()
    since: datetime | None = None
    message_type = "snapshot"
    try:
        while True:
            rows = await vessel_summaries(
                pool,
                max_age_min=settings.live_max_age_min,
                limit=10_000,
                bbox=bbox,
                under_way=under_way,
                received_after=since,
            )
            if rows or message_type == "snapshot":
                vessels = [VesselSummary(**row).model_dump(mode="json") for row in rows]
                await websocket.send_json({"type": message_type, "vessels": vessels})
                if rows:
                    since = max(row["received_at"] for row in rows)
                message_type = "update"
            await asyncio.sleep(settings.live_poll_interval_s)
    except (WebSocketDisconnect, RuntimeError):
        log.debug("Live client disconnected")
