"""Traffic density for the map heatmap: distinct vessels per grid cell over the last hours.

Counting vessels, not positions, keeps anchored and moored ships (which report all day) from
outweighing the shipping lanes. The grid is computed in PostgreSQL and cached for a few minutes,
so the heatmap costs one query per CACHE_S whatever the number of viewers.
"""

from __future__ import annotations

import asyncio
import time
from typing import Annotated

from fastapi import APIRouter, Query, Response

from ..db import Pool, fetch_all
from ..schemas import TrafficDensity

router = APIRouter(prefix="/traffic", tags=["traffic"])

# About 2.2 x 1.9 km at 64 N: longitude degrees shrink towards the pole.
CELL_LAT = 0.02
CELL_LON = 0.04
CACHE_S = 300

# Integer cell indices: one hash aggregate for the distinct (cell, vessel) pairs, one to count them.
_SQL = """
SELECT x, y, count(*)::int AS vessels
FROM (
    SELECT DISTINCT floor(lon / %(dlon)s)::int AS x, floor(lat / %(dlat)s)::int AS y, mmsi
    FROM serving.ais_positions
    WHERE ts > now() - make_interval(hours => %(hours)s)
) AS seen
GROUP BY x, y
"""

_cache: dict[int, tuple[float, bytes]] = {}  # hours -> (computed at, validated JSON)
_lock = asyncio.Lock()


@router.get("/density", response_model=TrafficDensity)
async def density(
    pool: Pool,
    hours: Annotated[int, Query(ge=1, le=72, description="Look-back window (serving keeps 3 days)")] = 24,
) -> Response:
    async with _lock:
        hit = _cache.get(hours)
        if hit and time.monotonic() - hit[0] < CACHE_S:
            return Response(hit[1], media_type="application/json")
        rows = await fetch_all(pool, _SQL, {"dlon": CELL_LON, "dlat": CELL_LAT, "hours": hours})
        grid = TrafficDensity(
            hours=hours,
            cell_lat_deg=CELL_LAT,
            cell_lon_deg=CELL_LON,
            max_vessels=max((r["vessels"] for r in rows), default=0),
            cells=[(_centre(r["x"], CELL_LON), _centre(r["y"], CELL_LAT), r["vessels"]) for r in rows],
        )
        body = grid.model_dump_json().encode()
        _cache[hours] = (time.monotonic(), body)
        return Response(body, media_type="application/json")


def _centre(index: int, size: float) -> float:
    return round((index + 0.5) * size, 3)
