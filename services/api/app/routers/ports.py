"""Port endpoints: reference list and expected/recent arrivals."""

from __future__ import annotations

import asyncio
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query

from ..db import Pool, fetch_all
from ..queries import resolve_port
from ..schemas import Port, PortArrivals

router = APIRouter(prefix="/ports", tags=["ports"])


@router.get("", response_model=list[Port])
async def list_ports(pool: Pool) -> list[dict]:
    return await fetch_all(pool, "SELECT * FROM ref.ports ORDER BY name")


@router.get("/{port}/arrivals", response_model=PortArrivals)
async def port_arrivals(
    port: str,
    pool: Pool,
    hours_ahead: Annotated[int, Query(ge=1, le=168)] = 24,
    hours_back: Annotated[int, Query(ge=0, le=720)] = 24,
) -> PortArrivals:
    """`port` accepts a UN/LOCODE (NOBGO) or a name/alias (Bergen)."""
    row = await resolve_port(pool, port)
    if row is None:
        raise HTTPException(status_code=404, detail=f"Unknown port: {port}")
    params = {"port_id": row["port_id"], "ahead": hours_ahead, "back": hours_back}
    expected, recent = await asyncio.gather(
        fetch_all(
            pool,
            "SELECT p.mmsi, s.name, p.eta_predicted, p.minutes_remaining, p.ais_eta, p.predicted_at "
            "FROM serving.eta_predictions p LEFT JOIN serving.vessel_static s USING (mmsi) "
            "WHERE p.destination_port_id = %(port_id)s "
            "AND p.eta_predicted BETWEEN now() AND now() + make_interval(hours => %(ahead)s) "
            "ORDER BY p.eta_predicted",
            params,
        ),
        fetch_all(
            pool,
            "SELECT a.mmsi, s.name, a.arrived_at FROM serving.port_arrivals a "
            "LEFT JOIN serving.vessel_static s USING (mmsi) "
            "WHERE a.port_id = %(port_id)s AND a.arrived_at > now() - make_interval(hours => %(back)s) "
            "ORDER BY a.arrived_at DESC",
            params,
        ),
    )
    return PortArrivals(port=Port(**row), expected=expected, recent=recent)  # type: ignore[arg-type]
