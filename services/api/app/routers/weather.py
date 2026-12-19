"""Weather near a point (latest Frost observations from Gold)."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Query

from ..db import Pool
from ..queries import nearest_stations, stations_with_weather
from ..schemas import StationWeather

router = APIRouter(prefix="/weather", tags=["weather"])


@router.get("/latest", response_model=list[StationWeather])
async def latest_weather(
    pool: Pool,
    lat: Annotated[float, Query(ge=-90, le=90)],
    lon: Annotated[float, Query(ge=-180, le=180)],
    radius_km: Annotated[float, Query(gt=0, le=300)] = 50.0,
) -> list[StationWeather]:
    return nearest_stations(await stations_with_weather(pool), [(lat, lon)], radius_km)


@router.get("/stations", response_model=list[StationWeather])
async def all_stations(pool: Pool) -> list[StationWeather]:
    """Every station with its latest observations (for the map's weather layer and the dashboard)."""
    return await stations_with_weather(pool)
