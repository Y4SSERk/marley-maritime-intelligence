"""Kystinfo geometry used by arrival detection, ETA training and live scoring (plain Python, no Spark).

  Fairways     distance from a position to the nearest fairway line (farled), capped at MAX_FAIRWAY_NM
  Anchorages   is a position inside an anchorage area; how many anchorages lie near a port

Distances use a local equirectangular projection (nautical miles), exact enough at these scales.
Both classes take GeoJSON geometries (dicts or JSON strings) in WGS 84 [lon, lat], as stored in
bronze.kystinfo_* and ref.*; a spatial grid keeps each lookup to a handful of segments or polygons.
"""

from __future__ import annotations

import itertools
import json
import math
from collections import defaultdict
from collections.abc import Iterable, Iterator
from typing import Any

NM_PER_DEG_LAT = 60.0
CELL_NM = 10.0  # grid cell size of the spatial indexes
MAX_FAIRWAY_NM = 10.0  # farther than this from any fairway: reported as MAX_FAIRWAY_NM
PORT_ANCHORAGE_NM = 10.0  # anchorages this close to a port centre count as the port's anchorages

Geometry = dict[str, Any] | str


def _geometry(value: Geometry) -> dict[str, Any]:
    return json.loads(value) if isinstance(value, str) else value


def _xy(lat: float, lon: float, lat0: float) -> tuple[float, float]:
    return lon * NM_PER_DEG_LAT * math.cos(math.radians(lat0)), lat * NM_PER_DEG_LAT


def _cell(x: float, y: float) -> tuple[int, int]:
    return math.floor(x / CELL_NM), math.floor(y / CELL_NM)


def _lines(geometry: dict[str, Any]) -> Iterator[list[list[float]]]:
    if geometry["type"] == "LineString":
        yield geometry["coordinates"]
    elif geometry["type"] == "MultiLineString":
        yield from geometry["coordinates"]


def _polygons(geometry: dict[str, Any]) -> Iterator[list[list[list[float]]]]:
    if geometry["type"] == "Polygon":
        yield geometry["coordinates"]
    elif geometry["type"] == "MultiPolygon":
        yield from geometry["coordinates"]


class Fairways:
    """Nearest-fairway distance. Segments are bucketed by grid cell in a projection centred on
    ``lat0`` (Norwegian waters by default), so a lookup reads the 3 x 3 cells around the point."""

    def __init__(self, geometries: Iterable[Geometry], lat0: float = 65.0) -> None:
        self.lat0 = lat0
        self.grid: dict[tuple[int, int], list[tuple[float, float, float, float]]] = defaultdict(list)
        for geometry in geometries:
            for line in _lines(_geometry(geometry)):
                points = [_xy(lat, lon, lat0) for lon, lat, *_ in line]
                for (x1, y1), (x2, y2) in itertools.pairwise(points):
                    self._index((x1, y1, x2, y2))

    def _index(self, segment: tuple[float, float, float, float]) -> None:
        x1, y1, x2, y2 = segment
        (cx1, cy1), (cx2, cy2) = _cell(min(x1, x2), min(y1, y2)), _cell(max(x1, x2), max(y1, y2))
        for cx in range(cx1, cx2 + 1):
            for cy in range(cy1, cy2 + 1):
                self.grid[(cx, cy)].append(segment)

    def __len__(self) -> int:
        return len(self.grid)

    def distance_nm(self, lat: float, lon: float) -> float:
        """Distance to the nearest fairway, at most MAX_FAIRWAY_NM."""
        x, y = _xy(lat, lon, self.lat0)
        cx, cy = _cell(x, y)
        best = MAX_FAIRWAY_NM
        for dx in (-1, 0, 1):
            for dy in (-1, 0, 1):
                for segment in self.grid.get((cx + dx, cy + dy), ()):
                    best = min(best, _segment_distance(x, y, segment))
        return best


def _segment_distance(x: float, y: float, segment: tuple[float, float, float, float]) -> float:
    x1, y1, x2, y2 = segment
    dx, dy = x2 - x1, y2 - y1
    length2 = dx * dx + dy * dy
    t = 0.0 if length2 == 0 else max(0.0, min(1.0, ((x - x1) * dx + (y - y1) * dy) / length2))
    return math.hypot(x - (x1 + t * dx), y - (y1 + t * dy))


class Anchorages:
    """Anchorage areas: point-in-polygon (outer ring minus holes) and counts near a point."""

    def __init__(self, geometries: Iterable[Geometry]) -> None:
        # (min_lat, min_lon, max_lat, max_lon, centre lat, centre lon, rings)
        self.areas: list[tuple[float, float, float, float, float, float, list[list[list[float]]]]] = []
        for geometry in geometries:
            for rings in _polygons(_geometry(geometry)):
                lons = [p[0] for p in rings[0]]
                lats = [p[1] for p in rings[0]]
                self.areas.append((min(lats), min(lons), max(lats), max(lons),
                                   sum(lats) / len(lats), sum(lons) / len(lons), rings))  # fmt: skip

    def __len__(self) -> int:
        return len(self.areas)

    def contains(self, lat: float, lon: float) -> bool:
        for min_lat, min_lon, max_lat, max_lon, _, _, rings in self.areas:
            inside = min_lat <= lat <= max_lat and min_lon <= lon <= max_lon and _inside(lon, lat, rings[0])
            if inside and not any(_inside(lon, lat, hole) for hole in rings[1:]):
                return True
        return False

    def count_near(self, lat: float, lon: float, radius_nm: float = PORT_ANCHORAGE_NM) -> int:
        """Anchorages whose centre lies within ``radius_nm`` of the point."""
        x, y = _xy(lat, lon, lat)
        count = 0
        for *_, c_lat, c_lon, _rings in self.areas:
            cx, cy = _xy(c_lat, c_lon, lat)
            count += math.hypot(cx - x, cy - y) <= radius_nm
        return count


def _inside(x: float, y: float, ring: list[list[float]]) -> bool:
    """Ray casting on one ring of [lon, lat] points."""
    inside = False
    j = len(ring) - 1
    for i in range(len(ring)):
        xi, yi = ring[i][0], ring[i][1]
        xj, yj = ring[j][0], ring[j][1]
        if (yi > y) != (yj > y) and x < (xj - xi) * (y - yi) / (yj - yi) + xi:
            inside = not inside
        j = i
    return inside
