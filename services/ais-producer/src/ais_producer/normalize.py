"""Open Waters events and NMEA lines -> clean AIS records.

Live events (Open Waters) already group the NMEA parts of one message and carry the receiver
time and station: see ``event_parts``. Plain NMEA lines (e.g. a HAIS export in NMEA) need:
  * tag blocks (``\\s:station,c:epoch*hh\\!BSVDM...``) carrying the receiver timestamp;
  * multi-part sentences that must be joined before decoding.
Both paths decode with pyais and drop AIS "not available" sentinel values (lat 91, speed 102.3, heading 511, ...).
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from pyais import decode

POSITION_TYPES = frozenset({1, 2, 3, 18, 19})
STATIC_TYPES = frozenset({5})

_TAG_TIME = re.compile(rb"(?:^|,)c:(\d+)")
_TAG_SOURCE = re.compile(rb"(?:^|,)s:([^,*]+)")


@dataclass(frozen=True)
class Sentence:
    observed_at: datetime  # receiver timestamp from the tag block, else local clock
    source: bytes  # receiving station from the tag block, b"" if absent
    body: bytes  # the NMEA sentence without its tag block


def split_tag_block(line: bytes, now: datetime) -> Sentence:
    """Separate an optional NMEA 4.0 tag block from the sentence."""
    if line.startswith(b"\\"):
        end = line.find(b"\\", 1)
        if end > 0:
            tag, body = line[1:end], line[end + 1 :]
            observed_at = now
            if match := _TAG_TIME.search(tag):
                epoch = int(match.group(1))
                if epoch > 10**11:  # milliseconds
                    epoch //= 1000
                observed_at = datetime.fromtimestamp(epoch, tz=UTC)
            source = match.group(1) if (match := _TAG_SOURCE.search(tag)) else b""
            return Sentence(observed_at, source, body)
    return Sentence(now, b"", line)


_FRACTION = re.compile(r"\.(\d+)")


def parse_event_time(value: Any, fallback: datetime) -> datetime:
    """Open Waters ``time`` is ISO 8601 UTC with up to nanoseconds; Python keeps microseconds."""
    if not isinstance(value, str) or not value:
        return fallback
    text = _FRACTION.sub(lambda m: "." + m.group(1)[:6], value.replace("Z", "+00:00"), count=1)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return fallback
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def event_parts(event: dict[str, Any], now: datetime) -> list[Sentence]:
    """The NMEA parts of one Open Waters event, stamped with the event's receiver time and station."""
    nmea = event.get("nmea") or []
    if isinstance(nmea, str):
        nmea = [nmea]
    observed_at = parse_event_time(event.get("time"), now)
    station = str(event.get("station") or event.get("source") or "").encode()
    return [Sentence(observed_at, station, line.strip().encode()) for line in nmea if line and line.strip()]


class FragmentAssembler:
    """Collects the parts of multi-part !xxVDM/!xxVDO sentences."""

    def __init__(self, max_age_s: float = 10.0) -> None:
        self._max_age_s = max_age_s
        self._pending: dict[tuple[bytes, bytes, bytes], tuple[float, list[Sentence | None]]] = {}

    def push(self, sentence: Sentence) -> list[Sentence] | None:
        """Return the complete list of parts once the last one arrives, else None."""
        fields = sentence.body.split(b",")
        if len(fields) < 7 or fields[0][-3:] not in (b"VDM", b"VDO"):
            return None
        try:
            total, number = int(fields[1]), int(fields[2])
        except ValueError:
            return None
        if total == 1:
            return [sentence]
        if not 1 <= number <= total:
            return None

        now = time.monotonic()
        self._expire(now)
        key = (sentence.source, fields[3], fields[4])  # station, sequential id, channel
        created, parts = self._pending.get(key, (now, [None] * total))
        if len(parts) != total:  # sequence id reused with a different part count
            created, parts = now, [None] * total
        parts[number - 1] = sentence
        if all(part is not None for part in parts):
            del self._pending[key]
            return [part for part in parts if part is not None]
        self._pending[key] = (created, parts)
        return None

    def _expire(self, now: float) -> None:
        stale = [key for key, (created, _) in self._pending.items() if now - created > self._max_age_s]
        for key in stale:
            del self._pending[key]


def decode_parts(parts: list[Sentence]) -> Any | None:
    """Decode one AIS message from its parts; None if the payload is invalid."""
    try:
        return decode(*[part.body for part in parts])
    except Exception:  # pyais raises several exception types for malformed payloads
        return None


def _epoch_ms(value: datetime) -> int:
    return int(value.timestamp() * 1000)


def _clean_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).replace("@", " ").strip()
    return text or None


def _positive(value: Any) -> float | None:
    return float(value) if value is not None and float(value) > 0 else None


def position_record(msg: Any, observed_at: datetime, received_at: datetime) -> dict[str, Any] | None:
    """Build an ais.positions payload, or None if the position is unusable."""
    data = msg.asdict()
    lat, lon = data.get("lat"), data.get("lon")
    if lat is None or lon is None:
        return None
    lat, lon = float(lat), float(lon)
    if not (-90 <= lat <= 90 and -180 <= lon <= 180) or (lat == 0 and lon == 0):
        return None  # 91 / 181 mean "not available"

    speed, course, heading = data.get("speed"), data.get("course"), data.get("heading")
    status = data.get("status")
    return {
        "mmsi": int(data["mmsi"]),
        "ts": _epoch_ms(observed_at),
        "lat": lat,
        "lon": lon,
        "sog": None if speed is None or float(speed) >= 102.3 else float(speed),
        "cog": None if course is None or float(course) >= 360 else float(course),
        "heading": None if heading is None or int(heading) >= 360 else int(heading),
        "nav_status": None if status is None else int(status),
        "msg_type": int(data["msg_type"]),
        "received_at": _epoch_ms(received_at),
    }


def infer_eta(month: Any, day: Any, hour: Any, minute: Any, now: datetime) -> datetime | None:
    """AIS ETA has no year: pick the candidate year that puts it closest to now."""
    try:
        month, day, hour, minute = int(month), int(day), int(hour), int(minute)
    except (TypeError, ValueError):
        return None
    if not (1 <= month <= 12 and 1 <= day <= 31 and 0 <= hour <= 23 and 0 <= minute <= 59):
        return None  # 0 / 24 / 60 mean "not available"
    candidates = []
    for year in (now.year - 1, now.year, now.year + 1):
        try:
            candidates.append(datetime(year, month, day, hour, minute, tzinfo=UTC))
        except ValueError:  # e.g. 29 February
            continue
    return min(candidates, key=lambda c: abs(c - now)) if candidates else None


def static_record(msg: Any, received_at: datetime) -> dict[str, Any]:
    """Build an ais.static payload from a type 5 message."""
    data = msg.asdict()

    def dimension(a: str, b: str) -> float | None:
        x, y = data.get(a) or 0, data.get(b) or 0
        return float(x + y) if x and y else None

    eta = infer_eta(data.get("month"), data.get("day"), data.get("hour"), data.get("minute"), received_at)
    imo = data.get("imo")
    ship_type = data.get("ship_type")
    return {
        "mmsi": int(data["mmsi"]),
        "imo": int(imo) if imo else None,
        "call_sign": _clean_text(data.get("callsign")),
        "name": _clean_text(data.get("shipname")),
        "ship_type": int(ship_type) if ship_type is not None else None,
        "length": dimension("to_bow", "to_stern"),
        "beam": dimension("to_port", "to_starboard"),
        "draught": _positive(data.get("draught")),
        "destination": _clean_text(data.get("destination")),
        "ais_eta": _epoch_ms(eta) if eta else None,
        "updated_at": _epoch_ms(received_at),
    }
