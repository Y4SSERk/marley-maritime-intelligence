"""SQL shared by several routes. Clauses are fixed strings; values always go through parameters."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from psycopg_pool import AsyncConnectionPool

from .db import Row, fetch_all, fetch_one
from .geo import haversine_km
from .schemas import StationWeather, WeatherObservation

# Not at anchor (1), moored (5) or aground (6), and actually moving. is_under_way() is the same rule in Python.
UNDER_WAY = "l.sog >= 0.5 AND (l.nav_status IS NULL OR l.nav_status NOT IN (1, 5, 6))"
_STOPPED_STATUSES = (1, 5, 6)


def is_under_way(vessel: Row) -> bool:
    return (vessel.get("sog") or 0.0) >= 0.5 and vessel.get("nav_status") not in _STOPPED_STATUSES


_VESSELS_SQL = """
SELECT l.mmsi, l.ts, l.lat, l.lon, l.sog, l.cog, l.heading, l.nav_status, l.received_at,
       s.name, s.ship_type, s.destination, s.ais_eta,
       p.eta_predicted, p.minutes_remaining, p.destination_port_id, p.predicted_at,
       s.updated_at AS static_updated_at
FROM serving.vessel_latest AS l
LEFT JOIN serving.vessel_static AS s ON s.mmsi = l.mmsi
LEFT JOIN serving.eta_predictions AS p ON p.mmsi = l.mmsi
WHERE {where}
ORDER BY l.received_at DESC
LIMIT %(limit)s
"""


async def vessel_summaries(
    pool: AsyncConnectionPool,
    *,
    max_age_min: int,
    limit: int,
    bbox: tuple[float, float, float, float] | None = None,
    under_way: bool = False,
    changed_since: datetime | None = None,
) -> list[Row]:
    """Live vessels, newest first. changed_since keeps those whose position, prediction or static data
    (name, destination, AIS ETA) was written after that time."""
    clauses = ["l.ts > now() - make_interval(mins => %(max_age)s)"]
    params: dict[str, Any] = {"max_age": max_age_min, "limit": limit}
    if bbox:
        clauses.append("l.lon BETWEEN %(min_lon)s AND %(max_lon)s AND l.lat BETWEEN %(min_lat)s AND %(max_lat)s")
        params.update(zip(("min_lon", "min_lat", "max_lon", "max_lat"), bbox, strict=True))
    if under_way:
        clauses.append(UNDER_WAY)
    if changed_since:
        clauses.append("(l.received_at > %(since)s OR p.predicted_at > %(since)s OR s.updated_at > %(since)s)")
        params["since"] = changed_since
    return await fetch_all(pool, _VESSELS_SQL.format(where=" AND ".join(clauses)), params)


async def resolve_port(pool: AsyncConnectionPool, text: str | None) -> Row | None:
    """Match a port id, name or free-text AIS destination against ref.ports."""
    if not text:
        return None
    return await fetch_one(
        pool,
        "SELECT * FROM ref.ports WHERE port_id = upper(%(t)s) OR upper(trim(%(t)s)) = ANY(aliases) LIMIT 1",
        {"t": text},
    )


async def stations_with_weather(pool: AsyncConnectionPool) -> list[StationWeather]:
    rows = await fetch_all(
        pool,
        "SELECT station_id, lat, lon, element, value, unit, observed_at "
        "FROM serving.weather_latest ORDER BY station_id, element",
    )
    stations: dict[str, StationWeather] = {}
    for row in rows:
        station = stations.setdefault(
            row["station_id"],
            StationWeather(
                station_id=row["station_id"], lat=row["lat"], lon=row["lon"], distance_km=None, observations=[]
            ),
        )
        station.observations.append(
            WeatherObservation(
                element=row["element"], value=row["value"], unit=row["unit"], observed_at=row["observed_at"]
            )
        )
    return list(stations.values())


def nearest_stations(
    stations: list[StationWeather], points: list[tuple[float, float]], radius_km: float
) -> list[StationWeather]:
    """Stations within radius_km of any point, closest first, with distance_km set."""
    result = []
    for station in stations:
        distance = min(haversine_km(lat, lon, station.lat, station.lon) for lat, lon in points)
        if distance <= radius_km:
            result.append(station.model_copy(update={"distance_km": round(distance, 1)}))
    return sorted(result, key=lambda s: s.distance_km or 0.0)
