"""Business rules shared by the Silver and Gold jobs (plain Python, no Spark; unit-tested).

Every threshold used to clean AIS, detect arrivals or classify weather lives here, so it is
documented and tested in one place.
"""

from __future__ import annotations

import re

# ---------------------------------------------------------------- Silver: valid positions

# Ship station MMSIs: 9 digits starting with a maritime identification digit 2-7.
# Excludes base stations (00...), SAR aircraft (111...), AtoN (99...) and handheld/test ids.
MMSI_MIN = 200_000_000
MMSI_MAX = 799_999_999
MAX_SOG_KN = 60.0  # faster than any vessel in these waters: a GPS jump
EARLIEST_TS = "2000-01-01"
MAX_CLOCK_SKEW_MIN = 10  # receiver clocks ahead of the batch run by more than this are wrong

# One position per vessel per slot: the same cadence as the live producer (POSITION_MIN_INTERVAL_S).
# Also removes the same message heard by several base stations.
POSITION_SLOT_S = 30

# ---------------------------------------------------------------- Silver: voyages and arrivals

STOP_SPEED_KN = 1.0  # slower than this inside a port area counts as stopped
# A port area is the port's main circle plus a circle of this radius around each of its ISPS
# facilities (Kystinfo ssn_ispshavneanlegg): quays outside the main harbour count as the port too.
FACILITY_RADIUS_NM = 0.5
NAV_STATUS_MOORED = 5
MIN_STOP_MIN = 10.0  # a stop shorter than this (pilot pick-up, slow pass, GPS jitter at a berth) is not an arrival
UNDERWAY_SPEED_KN = 3.0  # outside every port and at least this fast: the vessel is sailing
MAX_GAP_H = 6.0  # no position for this long: the track is broken, no voyage spans the gap
# The last position before entering the port must be this recent, else the arrival time is unknown
# (the vessel may have docked any time during the coverage gap).
MAX_ARRIVAL_GAP_MIN = 30.0
VOYAGE_LOOKBACK_DAYS = 3  # positions read before the first changed day, so open voyages are rebuilt whole

# ---------------------------------------------------------------- Gold

MAX_STATION_DISTANCE_NM = 30.0  # a Frost station farther from the port does not describe its weather
WEATHER_MATCH_MIN = 90  # observation must be this close in time to the arrival
WIND_ELEMENT = "wind_speed"
LEISURE_SHIP_TYPES = (36, 37)  # sailing, pleasure craft: excluded from Gold (GDPR, see README)

# Beaufort limits in m/s: <= 3 calm, 4-5 moderate, 6-7 strong, >= 8 gale.
WIND_CLASSES = ((5.5, "calm"), (10.8, "moderate"), (17.2, "strong"))


def vessel_type(ship_type: int | None) -> str:
    """AIS ship type code (ITU-R M.1371, table 53) -> coarse group used in Gold and dashboards."""
    if ship_type is None:
        return "unknown"
    t = int(ship_type)
    if t == 30:
        return "fishing"
    if t in LEISURE_SHIP_TYPES:
        return "leisure"
    if 40 <= t <= 49:
        return "high_speed"
    if t in (31, 32, 52) or 50 <= t <= 59:
        return "service"  # towing, pilot, SAR, tug, port tender, law enforcement, medical
    if 60 <= t <= 69:
        return "passenger"
    if 70 <= t <= 79:
        return "cargo"
    if 80 <= t <= 89:
        return "tanker"
    if t == 0:
        return "unknown"
    return "other"


def weather_condition(wind_speed_ms: float | None) -> str:
    if wind_speed_ms is None:
        return "unknown"
    for limit, label in WIND_CLASSES:
        if wind_speed_ms < limit:
            return label
    return "gale"


def season(month: int) -> str:
    return {
        12: "winter",
        1: "winter",
        2: "winter",
        3: "spring",
        4: "spring",
        5: "spring",
        6: "summer",
        7: "summer",
        8: "summer",
    }.get(month, "autumn")


# ---------------------------------------------------------------- destination matching

_SEPARATORS = re.compile(r"\s*(?:>|=>|->|/|\bTO\b)\s*")
_NOISE = re.compile(r"[^A-Z0-9ÆØÅ ]+")


def normalise_destination(text: str | None) -> list[str]:
    """Candidate port names in a crew-typed AIS destination, most likely first.

    "NOSVG>NOBGO" and "STAVANGER - BERGEN" name the next port last; "BERGEN,NO" carries a
    country suffix. Returns upper-case candidates with spacing squeezed.
    """
    if not text:
        return []
    upper = text.upper().strip()
    parts = [p for p in _SEPARATORS.split(upper) if p.strip()]
    if " - " in upper and len(parts) == 1:
        parts = upper.split(" - ")
    candidates: list[str] = []
    for part in reversed(parts):  # destination is the last leg
        clean = " ".join(_NOISE.sub(" ", part).split())
        if not clean:
            continue
        words = clean.split()
        for candidate in (clean, words[0], " ".join(words[:2])):
            if candidate not in candidates:
                candidates.append(candidate)
    return candidates


def match_destination(text: str | None, aliases: dict[str, str]) -> str | None:
    """UN/LOCODE of the port named in ``text``; ``aliases`` maps upper-case alias -> port_id."""
    for candidate in normalise_destination(text):
        port = aliases.get(candidate) or aliases.get(candidate.replace(" ", ""))
        if port:
            return port
    return None
