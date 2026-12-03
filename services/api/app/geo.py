"""Small geodesy helpers (no GIS dependency needed at this scale)."""

from __future__ import annotations

import math

EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(a))


def sample_line(lat1: float, lon1: float, lat2: float, lon2: float, step_km: float = 20.0) -> list[tuple[float, float]]:
    """Points every ~step_km on the straight line between two positions (endpoints included).

    Linear interpolation in lat/lon is accurate enough for coastal distances. It is a
    straight line, not the sailed route: fjords and islands are ignored.
    """
    distance = haversine_km(lat1, lon1, lat2, lon2)
    steps = max(1, math.ceil(distance / step_km))
    return [(lat1 + (lat2 - lat1) * i / steps, lon1 + (lon2 - lon1) * i / steps) for i in range(steps + 1)]


def parse_bbox(value: str) -> tuple[float, float, float, float]:
    """'min_lon,min_lat,max_lon,max_lat' -> tuple, validated."""
    parts = [float(p) for p in value.split(",")]
    if len(parts) != 4:
        raise ValueError("bbox must have 4 numbers: min_lon,min_lat,max_lon,max_lat")
    min_lon, min_lat, max_lon, max_lat = parts
    if not (-180 <= min_lon < max_lon <= 180 and -90 <= min_lat < max_lat <= 90):
        raise ValueError("bbox is out of range or min >= max")
    return min_lon, min_lat, max_lon, max_lat
