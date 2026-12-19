"""Vessel endpoints: live map list, vessel status, track, ETA and weather on route."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, HTTPException, Path, Query, Request

from ..db import Pool, fetch_all, fetch_one, fetch_one_or_404
from ..geo import parse_bbox, sample_line
from ..queries import nearest_stations, resolve_port, stations_with_weather, vessel_summaries
from ..schemas import (
    EtaPrediction,
    RouteWeather,
    TrackPoint,
    VesselDetail,
    VesselMatch,
    VesselPosition,
    VesselStatic,
    VesselSummary,
)

router = APIRouter(prefix="/vessels", tags=["vessels"])

Mmsi = Annotated[int, Path(ge=100_000_000, le=999_999_999, description="9-digit MMSI")]

_PREDICTION_SQL = """
SELECT *, EXTRACT(EPOCH FROM (ais_eta - eta_predicted)) / 60.0 AS ais_eta_minus_predicted_min
FROM serving.eta_predictions WHERE mmsi = %(mmsi)s
"""


@router.get("", response_model=list[VesselSummary])
async def list_vessels(
    request: Request,
    pool: Pool,
    bbox: Annotated[
        str | None, Query(description="min_lon,min_lat,max_lon,max_lat", examples=["4,57.5,31.5,71.5"])
    ] = None,
    under_way: Annotated[bool, Query(description="Only vessels moving and not moored/anchored")] = False,
    max_age_min: Annotated[int | None, Query(ge=1, le=1440, description="Max age of last position")] = None,
    limit: Annotated[int, Query(ge=1, le=10_000)] = 5000,
) -> list[dict]:
    try:
        box = parse_bbox(bbox) if bbox else None
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return await vessel_summaries(
        pool,
        max_age_min=max_age_min or request.app.state.settings.live_max_age_min,
        limit=limit,
        bbox=box,
        under_way=under_way,
    )


@router.get("/search", response_model=list[VesselMatch])
async def search_vessels(
    pool: Pool,
    q: Annotated[str, Query(min_length=2, max_length=40, description="Part of a vessel name")],
    limit: Annotated[int, Query(ge=1, le=50)] = 10,
) -> list[dict]:
    """Vessels whose AIS name contains `q`, the most recently heard first."""
    pattern = "%" + q.strip().upper().translate(str.maketrans("", "", "%_\\")) + "%"  # LIKE wildcards are data
    return await fetch_all(
        pool,
        "SELECT s.mmsi, s.name, s.ship_type, s.destination, l.ts AS last_seen FROM serving.vessel_static s "
        "LEFT JOIN serving.vessel_latest l USING (mmsi) WHERE upper(s.name) LIKE %(p)s "
        "ORDER BY l.ts DESC NULLS LAST LIMIT %(limit)s",
        {"p": pattern, "limit": limit},
    )


@router.get("/{mmsi}", response_model=VesselDetail)
async def vessel_status(mmsi: Mmsi, pool: Pool) -> VesselDetail:
    position = await fetch_one(pool, "SELECT * FROM serving.vessel_latest WHERE mmsi = %(mmsi)s", {"mmsi": mmsi})
    static = await fetch_one(pool, "SELECT * FROM serving.vessel_static WHERE mmsi = %(mmsi)s", {"mmsi": mmsi})
    prediction = await fetch_one(pool, _PREDICTION_SQL, {"mmsi": mmsi})
    if position is None and static is None:
        raise HTTPException(status_code=404, detail=f"No AIS data for MMSI {mmsi}")
    return VesselDetail(
        mmsi=mmsi,
        position=VesselPosition(**position) if position else None,
        static=VesselStatic(**static) if static else None,
        prediction=EtaPrediction(**prediction) if prediction else None,
    )


@router.get("/{mmsi}/track", response_model=list[TrackPoint])
async def vessel_track(
    mmsi: Mmsi,
    pool: Pool,
    hours: Annotated[int, Query(ge=1, le=72)] = 6,
) -> list[dict]:
    return await fetch_all(
        pool,
        "SELECT ts, lat, lon, sog, cog FROM serving.ais_positions "
        "WHERE mmsi = %(mmsi)s AND ts > now() - make_interval(hours => %(hours)s) ORDER BY ts",
        {"mmsi": mmsi, "hours": hours},
    )


@router.get("/{mmsi}/eta", response_model=EtaPrediction)
async def vessel_eta(mmsi: Mmsi, pool: Pool) -> dict:
    return await fetch_one_or_404(
        pool, _PREDICTION_SQL, {"mmsi": mmsi}, detail=f"No ETA prediction yet for MMSI {mmsi}"
    )


@router.get("/{mmsi}/weather", response_model=RouteWeather)
async def weather_on_route(
    mmsi: Mmsi,
    pool: Pool,
    radius_km: Annotated[float, Query(gt=0, le=200)] = 30.0,
) -> RouteWeather:
    position = await fetch_one_or_404(
        pool,
        "SELECT lat, lon FROM serving.vessel_latest WHERE mmsi = %(mmsi)s",
        {"mmsi": mmsi},
        detail=f"No position for MMSI {mmsi}",
    )
    target = await fetch_one(
        pool,
        "SELECT p.destination_port_id, s.destination FROM serving.vessel_latest l "
        "LEFT JOIN serving.eta_predictions p USING (mmsi) LEFT JOIN serving.vessel_static s USING (mmsi) "
        "WHERE l.mmsi = %(mmsi)s",
        {"mmsi": mmsi},
    )
    port = await resolve_port(pool, (target or {}).get("destination_port_id") or (target or {}).get("destination"))
    if port is None:
        raise HTTPException(status_code=404, detail=f"Destination of MMSI {mmsi} is unknown or not a known port")

    points = sample_line(position["lat"], position["lon"], port["lat"], port["lon"])
    stations = nearest_stations(await stations_with_weather(pool), points, radius_km)
    return RouteWeather(
        mmsi=mmsi,
        destination_port_id=port["port_id"],
        stations=stations,
        note="Stations near the straight line from the current position to the port"
        + ("" if stations else "; no station within range"),
    )
