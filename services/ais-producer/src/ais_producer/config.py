"""Producer settings, read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass

from .source import BBox

# Open Waters allows 2 concurrent streams per client (anonymous and personal token alike), each with its own
# message-rate cap; events above the cap are thinned silently. Each stream is one WebSocket subscription.
MAX_STREAMS = 2

# Personal token (400 sq deg, 50 messages/s per stream): the whole Norwegian coast, Skagerrak to the Russian border,
# split in two streams of similar traffic (snapshot 2026-12-03: ~300 vs ~440 moving vessels).
#   stream 1: Skagerrak, Oslofjord and the west coast up to 63 N (39 sq deg)
#   stream 2: Mid-Norway 63-67 N, then Nordland, Troms and Finnmark 67-71.5 N (130 sq deg)
# The boxes touch but do not overlap, so no event arrives on both streams.
DEFAULT_STREAMS_TOKEN = "57.8,4.0,63.0,11.5|63.0,5.0,67.0,15.0;67.0,11.0,71.5,31.0"

# Anonymous (100 sq deg, 20 messages/s per stream): approaches to the five reference ports only.
#   stream 1: Oslofjord and the west coast Stavanger-Bergen; stream 2: Trondheimsfjord and Tromso.
DEFAULT_STREAMS_ANONYMOUS = "58.8,9.8,60.0,11.2;58.5,4.5,61.0,6.5|63.0,8.5,64.2,11.0;69.0,16.5,70.5,20.5"


def _env(name: str, default: str | None = None) -> str:
    # Empty counts as unset: docker-compose passes "" for a variable left blank in .env.
    value = os.getenv(name) or default
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def parse_bboxes(value: str) -> list[BBox]:
    """'minLat,minLon,maxLat,maxLon;...' -> list of boxes."""
    boxes: list[BBox] = []
    for chunk in filter(None, (part.strip() for part in value.split(";"))):
        numbers = [float(n) for n in chunk.split(",")]
        if len(numbers) != 4:
            raise ValueError(f"Bounding box needs 4 numbers (minLat,minLon,maxLat,maxLon): {chunk!r}")
        min_lat, min_lon, max_lat, max_lon = numbers
        if not (-90 <= min_lat < max_lat <= 90 and -180 <= min_lon < max_lon <= 180):
            raise ValueError(f"Invalid bounding box: {chunk!r}")
        boxes.append((min_lat, min_lon, max_lat, max_lon))
    if not boxes:
        raise ValueError("Stream has no bounding box")
    return boxes


def parse_streams(value: str) -> list[list[BBox]]:
    """'box;box|box;box' -> one list of boxes per stream ('|' separates streams, ';' separates boxes)."""
    streams = [parse_bboxes(part) for part in value.split("|") if part.strip()]
    if not streams:
        raise ValueError("OPENWATERS_STREAMS is empty")
    if len(streams) > MAX_STREAMS:
        raise ValueError(f"Open Waters allows at most {MAX_STREAMS} concurrent streams, got {len(streams)}")
    return streams


def area_sq_deg(boxes: list[BBox]) -> float:
    return sum((max_lat - min_lat) * (max_lon - min_lon) for min_lat, min_lon, max_lat, max_lon in boxes)


@dataclass(frozen=True)
class Settings:
    openwaters_url: str
    openwaters_streams: list[list[BBox]]
    openwaters_token: str | None
    openwaters_user_agent: str
    kafka_bootstrap: str
    topic_raw: str
    topic_positions: str
    topic_static: str
    position_min_interval_s: float
    static_resend_interval_s: float
    stream_timeout_s: float
    stats_interval_s: float
    log_level: str
    heartbeat_file: str

    @classmethod
    def from_env(cls) -> Settings:
        token = os.getenv("OPENWATERS_TOKEN") or None
        default_streams = DEFAULT_STREAMS_TOKEN if token else DEFAULT_STREAMS_ANONYMOUS
        return cls(
            openwaters_url=_env("OPENWATERS_URL", "wss://ais.openwaters.io/v1/stream"),
            openwaters_streams=parse_streams(_env("OPENWATERS_STREAMS", default_streams)),
            openwaters_token=token,
            openwaters_user_agent=_env("OPENWATERS_USER_AGENT", "marley-ais-producer/0.1"),
            kafka_bootstrap=_env("KAFKA_BOOTSTRAP", "localhost:9092"),
            topic_raw=_env("TOPIC_AIS_RAW", "ais.raw"),
            topic_positions=_env("TOPIC_AIS_POSITIONS", "ais.positions"),
            topic_static=_env("TOPIC_AIS_STATIC", "ais.static"),
            position_min_interval_s=float(_env("POSITION_MIN_INTERVAL_S", "30")),
            static_resend_interval_s=float(_env("STATIC_RESEND_INTERVAL_S", "3600")),
            stream_timeout_s=float(_env("AIS_STREAM_TIMEOUT_S", "60")),
            stats_interval_s=float(_env("STATS_INTERVAL_S", "60")),
            log_level=_env("LOG_LEVEL", "INFO"),
            # Touched while events flow; the Docker healthcheck reads its age.
            heartbeat_file=_env("HEARTBEAT_FILE", "/tmp/ais-producer.heartbeat"),
        )
