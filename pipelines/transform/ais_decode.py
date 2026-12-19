"""NMEA AIS decoding for Silver (plain Python with pyais, no Spark; unit-tested).

Bronze keeps one NMEA sentence per row. Silver groups the parts of multi-part messages
(Spark, transform/silver_ais.py), then decodes each message with ``decode_message``. AIS "not
available" values (lat 91, lon 181, speed 102.3, course 360, heading 511, ETA month 0 ...)
become None, the same rules as the live producer (services/ais-producer normalize.py).
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Any

from pyais import decode

POSITION_TYPES = frozenset({1, 2, 3, 18, 19})
STATIC_TYPES = frozenset({5})

_TAG_BLOCK = re.compile(r"^\\([^\\]*)\\")


def split_tag_block(line: str) -> tuple[dict[str, str], str]:
    r"""``\s:2573135,c:1617235200*0A\!BSVDM,...`` -> ({"s": "2573135", "c": "1617235200"}, "!BSVDM,...")."""
    line = line.strip()
    match = _TAG_BLOCK.match(line)
    if not match:
        return {}, line
    tags: dict[str, str] = {}
    for item in match.group(1).split("*")[0].split(","):
        key, _, value = item.partition(":")
        if key and value:
            tags[key] = value
    return tags, line[match.end() :]


def _num(value: Any) -> float | None:
    return None if value is None else float(value)


def _text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).replace("@", " ").strip()
    return text or None


def infer_eta(month: Any, day: Any, hour: Any, minute: Any, now: datetime) -> datetime | None:
    """AIS ETA has no year: pick the candidate year that puts it closest to ``now``."""
    try:
        month, day, hour, minute = int(month), int(day), int(hour), int(minute)
    except (TypeError, ValueError):
        return None
    if not (1 <= month <= 12 and 1 <= day <= 31 and 0 <= hour <= 23 and 0 <= minute <= 59):
        return None
    candidates = []
    for year in (now.year - 1, now.year, now.year + 1):
        try:
            candidates.append(datetime(year, month, day, hour, minute, tzinfo=UTC))
        except ValueError:  # e.g. 29 February
            continue
    return min(candidates, key=lambda c: abs(c - now)) if candidates else None


def decode_message(sentences: list[str], observed_at: datetime | None = None) -> dict[str, Any] | None:
    """Decode one AIS message (its sentences in part order) into a flat record.

    Returns None for undecodable payloads and for message types Silver does not use.
    Keys not relevant to the message type are None.
    """
    bodies = [split_tag_block(s)[1].encode() for s in sentences]
    try:
        data = decode(*bodies).asdict()
    except Exception:  # pyais raises several exception types for malformed payloads
        return None

    msg_type = int(data.get("msg_type") or 0)
    mmsi = data.get("mmsi")
    if mmsi is None or msg_type not in POSITION_TYPES | STATIC_TYPES:
        return None
    record: dict[str, Any] = dict.fromkeys(RECORD_FIELDS)
    record.update(msg_type=msg_type, mmsi=int(mmsi))

    if msg_type in POSITION_TYPES:
        lat, lon = _num(data.get("lat")), _num(data.get("lon"))
        speed, course, heading = _num(data.get("speed")), _num(data.get("course")), data.get("heading")
        status = data.get("status")
        record.update(
            lat=None if lat is None or abs(lat) > 90 else lat,
            lon=None if lon is None or abs(lon) > 180 else lon,
            sog=None if speed is None or speed >= 102.3 else speed,
            cog=None if course is None or course >= 360 else course,
            heading=None if heading is None or int(heading) >= 360 else int(heading),
            nav_status=None if status is None else int(status),
        )
        return record

    def dimension(a: str, b: str) -> float | None:
        x, y = data.get(a) or 0, data.get(b) or 0
        return float(x + y) if x and y else None

    draught = _num(data.get("draught"))
    ship_type = data.get("ship_type")
    eta = None
    if observed_at is not None:
        eta = infer_eta(data.get("month"), data.get("day"), data.get("hour"), data.get("minute"), observed_at)
    record.update(
        imo=int(data["imo"]) if data.get("imo") else None,
        call_sign=_text(data.get("callsign")),
        name=_text(data.get("shipname")),
        ship_type=int(ship_type) if ship_type is not None else None,
        length=dimension("to_bow", "to_stern"),
        beam=dimension("to_port", "to_starboard"),
        draught=draught if draught and draught > 0 else None,
        destination=_text(data.get("destination")),
        ais_eta=eta,
    )
    return record


RECORD_FIELDS = (
    "msg_type",
    "mmsi",
    "lat",
    "lon",
    "sog",
    "cog",
    "heading",
    "nav_status",
    "imo",
    "call_sign",
    "name",
    "ship_type",
    "length",
    "beam",
    "draught",
    "destination",
    "ais_eta",
)
