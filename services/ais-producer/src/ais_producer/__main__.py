"""Entry point: python -m ais_producer

Reads the Open Waters live AIS WebSocket and writes:
  ais.raw        every NMEA line received, with source and licence (JSON, no key) -> Bronze (daily batch)
  ais.positions  decoded positions, down-sampled per MMSI (Connect JSON) -> PostgreSQL + scoring
  ais.static     type 5 static/voyage data, on change (Connect JSON)    -> PostgreSQL
"""

from __future__ import annotations

import json
import logging
import signal
import time
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from confluent_kafka import KafkaError, Message, Producer

from .config import Settings
from .envelope import POSITION_SCHEMA, STATIC_SCHEMA, envelope
from .normalize import (
    POSITION_TYPES,
    STATIC_TYPES,
    decode_parts,
    event_parts,
    position_record,
    static_record,
)
from .source import read_events

log = logging.getLogger("ais_producer")

HEARTBEAT_INTERVAL_S = 10.0


class AisPipeline:
    def __init__(self, settings: Settings, producer: Producer) -> None:
        self.s = settings
        self.producer = producer
        self.last_position: dict[int, float] = {}  # mmsi -> observed epoch seconds
        self.last_static: dict[int, tuple[float, str]] = {}  # mmsi -> (sent at, fingerprint)
        self.stats: Counter[str] = Counter()

    def _send(self, topic: str, value: bytes, key: str | None = None) -> None:
        try:
            self.producer.produce(topic, value=value, key=key, on_delivery=self._on_delivery)
        except BufferError:  # local queue full: let librdkafka drain, then retry once
            self.producer.poll(1.0)
            self.producer.produce(topic, value=value, key=key, on_delivery=self._on_delivery)

    def _on_delivery(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            self.stats["delivery_errors"] += 1
            if self.stats["delivery_errors"] <= 10:
                log.error("Delivery to %s failed: %s", msg.topic(), err)

    def handle_event(self, event: dict[str, Any]) -> None:
        now = datetime.now(UTC)
        parts = event_parts(event, now)
        self.stats["events"] += 1
        if not parts:
            self.stats["events_without_nmea"] += 1
            return

        for part in parts:
            raw = {
                "received_at": now.isoformat(),
                "observed_at": part.observed_at.isoformat(),
                "raw": part.body.decode("ascii", errors="replace"),
                "source": event.get("source"),
                "station": event.get("station"),
                "license": event.get("license"),
            }
            self._send(self.s.topic_raw, json.dumps(raw, separators=(",", ":")).encode())

        msg = decode_parts(parts)
        if msg is None:
            self.stats["decode_errors"] += 1
            return

        msg_type = int(msg.msg_type)
        if msg_type in POSITION_TYPES:
            self._handle_position(msg, parts[0].observed_at, now)
        elif msg_type in STATIC_TYPES:
            self._handle_static(msg, now)

    def _handle_position(self, msg: Any, observed_at: datetime, now: datetime) -> None:
        record = position_record(msg, observed_at, now)
        if record is None:
            self.stats["positions_invalid"] += 1
            return
        mmsi, observed = record["mmsi"], observed_at.timestamp()
        if observed - self.last_position.get(mmsi, 0.0) < self.s.position_min_interval_s:
            self.stats["positions_skipped"] += 1
            return
        self.last_position[mmsi] = observed
        self._send(self.s.topic_positions, envelope(POSITION_SCHEMA, record), key=str(mmsi))
        self.stats["positions_sent"] += 1

    def _handle_static(self, msg: Any, now: datetime) -> None:
        record = static_record(msg, now)
        mmsi = record["mmsi"]
        fingerprint = json.dumps({k: v for k, v in record.items() if k != "updated_at"}, sort_keys=True)
        sent_at, previous = self.last_static.get(mmsi, (0.0, ""))
        if fingerprint == previous and time.time() - sent_at < self.s.static_resend_interval_s:
            return
        self.last_static[mmsi] = (time.time(), fingerprint)
        self._send(self.s.topic_static, envelope(STATIC_SCHEMA, record), key=str(mmsi))
        self.stats["static_sent"] += 1


def main() -> None:
    settings = Settings.from_env()
    logging.basicConfig(level=settings.log_level, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    signal.signal(signal.SIGTERM, signal.default_int_handler)  # docker stop -> KeyboardInterrupt -> flush

    producer = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "client.id": "marley-ais-producer",
            "enable.idempotence": True,
            "compression.type": "zstd",  # best ratio; the inline Connect schemas compress away
            "linger.ms": 50,
            "queue.buffering.max.messages": 200_000,
        }
    )
    pipeline = AisPipeline(settings, producer)
    next_stats = time.monotonic() + settings.stats_interval_s
    heartbeat = Path(settings.heartbeat_file)
    next_heartbeat = 0.0
    log.info("Streaming AIS from %s to %s", settings.openwaters_url, settings.kafka_bootstrap)
    events = read_events(
        settings.openwaters_url,
        settings.openwaters_bboxes,
        settings.openwaters_user_agent,
        settings.openwaters_token,
        settings.stream_timeout_s,
    )

    try:
        for event in events:
            pipeline.handle_event(event)
            producer.poll(0)
            if time.monotonic() >= next_heartbeat:
                heartbeat.touch()
                next_heartbeat = time.monotonic() + HEARTBEAT_INTERVAL_S
            if time.monotonic() >= next_stats:
                log.info("stats %s", dict(pipeline.stats))
                pipeline.stats.clear()
                next_stats = time.monotonic() + settings.stats_interval_s
    except KeyboardInterrupt:
        log.info("Stopping")
    finally:
        remaining = producer.flush(10)
        if remaining:
            log.warning("%d messages not delivered at shutdown", remaining)


if __name__ == "__main__":
    main()
