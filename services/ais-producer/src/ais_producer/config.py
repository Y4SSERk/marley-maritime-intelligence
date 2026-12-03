"""Producer settings, read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass

from .source import BBox

# Approaches to the five reference ports (Oslofjord, west coast Stavanger-Bergen, Trondheimsfjord, Tromso):
# about 16 sq deg, inside the anonymous limit of 100 sq deg and 20 messages/s per stream.
DEFAULT_BBOXES = "58.8,9.8,60.0,11.2;58.5,4.5,61.0,6.5;63.0,8.5,64.2,11.0;69.0,16.5,70.5,20.5"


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
        raise ValueError("OPENWATERS_BBOXES is empty")
    return boxes


@dataclass(frozen=True)
class Settings:
    openwaters_url: str
    openwaters_bboxes: list[BBox]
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
        return cls(
            openwaters_url=_env("OPENWATERS_URL", "wss://ais.openwaters.io/v1/stream"),
            openwaters_bboxes=parse_bboxes(_env("OPENWATERS_BBOXES", DEFAULT_BBOXES)),
            openwaters_token=os.getenv("OPENWATERS_TOKEN") or None,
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
