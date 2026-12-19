"""ETA features: one definition for training (ml/dataset.py, Spark) and live scoring (stream processor).

Plain Python, no Spark, so the stream processor imports it as is. ml/dataset.py computes the same
features with Spark columns; tests/test_features.py pins the formulas.

A row describes a vessel under way at time ``ts`` towards port P (centre lat/lon, radius):

  voyage   remaining_nm (great circle to P), dist_speed_min (remaining / speed, the naive ETA),
           sog, avg_sog_1h and closing_speed_1h (rolling last hour), course_dev (|COG - bearing to P|)
  waters   fairway_nm (distance to the nearest Kystinfo fairway, capped), port_anchorages (anchorage
           areas within 10 nm of P: ports with anchorages see more waiting before berthing)
  vessel   vessel_type (code), length, draught
  weather  nearest Frost station within 30 nm: wind speed, direction, gust, wave height, visibility
  traffic  vessels_to_port (other vessels heading to P), port_arrivals_7d (arrivals at P in the 7 days before)
  time     hour, day_of_week (0 = Monday), month (UTC)

Elapsed time since departure is left out on purpose: live, a vessel is often first seen mid-voyage,
so its departure is unknown and the feature would differ between training and serving.
Missing values become MISSING (or MISSING_CLOSING for the signed closing speed): Spark trees need numbers.
"""

from __future__ import annotations

import math
from collections import deque
from collections.abc import Mapping, Sequence
from datetime import datetime

from transform import rules

FEATURES: tuple[str, ...] = (
    "remaining_nm", "dist_speed_min", "sog", "avg_sog_1h", "closing_speed_1h", "course_dev",
    "fairway_nm", "port_anchorages",
    "vessel_type", "length", "draught",
    "wind_speed", "wind_from_direction", "wind_gust", "wave_height", "visibility",
    "vessels_to_port", "port_arrivals_7d",
    "hour", "day_of_week", "month",
)  # fmt: skip

# Readable names for the factors shown on the map and used by the agent (FR-11).
LABELS = {
    "remaining_nm": "remaining distance", "dist_speed_min": "distance / speed", "sog": "current speed",
    "avg_sog_1h": "average speed (1 h)", "closing_speed_1h": "closing speed (1 h)", "course_dev": "course deviation",
    "fairway_nm": "distance to fairway", "port_anchorages": "anchorages near port",
    "vessel_type": "vessel type", "length": "length", "draught": "draught", "wind_speed": "wind speed",
    "wind_from_direction": "wind direction", "wind_gust": "wind gusts", "wave_height": "wave height",
    "visibility": "visibility", "vessels_to_port": "traffic to port", "port_arrivals_7d": "port arrival rate",
    "hour": "hour of day", "day_of_week": "day of week", "month": "season",
}  # fmt: skip

# Frost element -> feature (elements listed in pipelines/config/frost.yaml; absent ones stay MISSING).
WEATHER_ELEMENTS = {
    "wind_speed": "wind_speed",
    "wind_from_direction": "wind_from_direction",
    "max(wind_speed_of_gust PT1H)": "wind_gust",
    "sea_surface_wave_significant_height": "wave_height",
    "visibility_in_air_horizontal": "visibility",
}
VESSEL_TYPES = ("cargo", "tanker", "passenger", "fishing", "high_speed", "service", "leisure", "other", "unknown")

MISSING = -1.0
MISSING_CLOSING = -99.0  # closing speed can be negative (sailing away), so -1 is a real value

UNDER_WAY_MIN_SOG = 0.5  # same rule as the API (services/api/app/queries.py UNDER_WAY)
STOPPED_NAV_STATUS = (1, 5, 6)  # at anchor, moored, aground
WINDOW_S = 3600  # rolling window of avg_sog_1h and closing_speed_1h
MIN_CLOSING_S = 600  # closing speed needs at least 10 minutes of track
SAMPLE_S = 300  # training rows: one position per vessel per 5 minutes
MAX_HORIZON_MIN = 72 * 60  # rows further than 72 h from arrival are not used (same horizon as drift monitoring)
MAX_STATION_NM = rules.MAX_STATION_DISTANCE_NM
TRAFFIC_WINDOW_MIN = 30  # live: a vessel heading to a port counts for this long after its last prediction
EARTH_RADIUS_NM = 3440.065


def is_under_way(sog: float | None, nav_status: int | None) -> bool:
    return sog is not None and sog >= UNDER_WAY_MIN_SOG and nav_status not in STOPPED_NAV_STATUS


def haversine_nm(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * EARTH_RADIUS_NM * math.asin(math.sqrt(a))


def bearing_deg(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Initial great-circle bearing from point 1 to point 2, 0-360."""
    p1, p2, dl = math.radians(lat1), math.radians(lat2), math.radians(lon2 - lon1)
    x = math.sin(dl) * math.cos(p2)
    y = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(x, y)) + 360) % 360


def course_deviation(cog: float | None, bearing: float) -> float | None:
    """Angle between the course over ground and the bearing to the port, 0-180."""
    if cog is None:
        return None
    d = abs(cog - bearing) % 360
    return 360 - d if d > 180 else d


def dist_speed_min(remaining_nm: float, sog: float | None) -> float | None:
    """The distance / speed baseline, in minutes."""
    if sog is None or sog < UNDER_WAY_MIN_SOG:
        return None
    return remaining_nm / sog * 60


def vessel_type_code(ship_type: int | None) -> int:
    return VESSEL_TYPES.index(rules.vessel_type(ship_type))


def day_of_week(ts: datetime) -> int:
    return ts.weekday()  # 0 = Monday; Spark: (dayofweek(ts) + 5) % 7


def vector(values: Mapping[str, float | int | None], names: Sequence[str] = FEATURES) -> list[float]:
    """Feature values in model order (``names``: the features the model was trained on), with the
    missing-value sentinels."""
    out = []
    for name in names:
        value = values.get(name)
        if value is None or (isinstance(value, float) and math.isnan(value)):
            out.append(MISSING_CLOSING if name == "closing_speed_1h" else MISSING)
        else:
            out.append(float(value))
    return out


class Track:
    """The last hour of one vessel's positions towards one port: avg_sog_1h and closing_speed_1h.

    Same definition as the Spark window in ml/dataset.py: the frame holds positions with
    ts in [now - WINDOW_S, now], the current one included.
    """

    __slots__ = ("points", "port_id")

    def __init__(self, port_id: str) -> None:
        self.port_id = port_id
        self.points: deque[tuple[float, float | None, float]] = deque()  # (ts seconds, sog, remaining_nm)

    def add(self, ts_s: float, sog: float | None, remaining_nm: float) -> tuple[float | None, float | None]:
        if self.points and ts_s < self.points[-1][0]:
            return self._stats(ts_s, sog, remaining_nm)  # out-of-order position: use, don't store
        self.points.append((ts_s, sog, remaining_nm))
        while self.points[0][0] < ts_s - WINDOW_S:
            self.points.popleft()
        return self._stats(ts_s, sog, remaining_nm)

    def _stats(self, ts_s: float, sog: float | None, remaining_nm: float) -> tuple[float | None, float | None]:
        frame = [p for p in self.points if ts_s - WINDOW_S <= p[0] <= ts_s]
        speeds = [p[1] for p in frame if p[1] is not None]
        avg_sog = sum(speeds) / len(speeds) if speeds else sog
        t0, _, rem0 = frame[0] if frame else (ts_s, None, remaining_nm)
        closing = (rem0 - remaining_nm) / ((ts_s - t0) / 3600) if ts_s - t0 >= MIN_CLOSING_S else None
        return avg_sog, closing
