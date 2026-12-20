"""AisPipeline without Kafka: what goes to each topic, down-sampling, and static data sent on change."""

from __future__ import annotations

import dataclasses
import json
from datetime import UTC, datetime, timedelta

import pytest

from ais_producer.__main__ import AisPipeline
from ais_producer.config import Settings

T0 = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)
TYPE1 = "!AIVDM,1,1,,B,15NG6V0P01G?cFhE`R2IU?wn28R>,0*05"
TYPE5 = ["!AIVDM,2,1,1,A,55?MbV02;H;s<HtKR20EHE:0@T4@Dn2222222216L961O5Gf0NSQEp6ClRp8,0*1C",
         "!AIVDM,2,2,1,A,88888888880,2*25"]  # fmt: skip


class FakeProducer:
    def __init__(self, full_once: bool = False) -> None:
        self.sent: list[tuple[str, bytes, str | None]] = []
        self.full_once, self.polls = full_once, 0

    def produce(self, topic: str, value: bytes, key: str | None = None, on_delivery=None) -> None:
        if self.full_once:
            self.full_once = False
            raise BufferError
        self.sent.append((topic, value, key))

    def poll(self, timeout: float) -> int:
        self.polls += 1
        return 0

    def topics(self) -> list[str]:
        return [topic for topic, _, _ in self.sent]


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch) -> Settings:
    monkeypatch.delenv("OPENWATERS_STREAMS", raising=False)
    return dataclasses.replace(Settings.from_env(), position_min_interval_s=30, static_resend_interval_s=3600)


def event(nmea, at: datetime = T0) -> dict:
    return {"nmea": nmea, "time": at.isoformat(), "source": "openwaters", "station": "S1", "license": "CC-BY"}


def test_position_goes_to_raw_and_positions_keyed_by_mmsi(settings: Settings) -> None:
    producer = FakeProducer()
    pipeline = AisPipeline(settings, producer)
    pipeline.handle_event(event(TYPE1))
    assert producer.topics() == ["ais.raw", "ais.positions"]
    raw = json.loads(producer.sent[0][1])
    assert raw["raw"] == TYPE1 and raw["license"] == "CC-BY"
    _, value, key = producer.sent[1]
    assert key == "367380120" and json.loads(value)["payload"]["mmsi"] == 367380120
    assert pipeline.stats["positions_sent"] == 1


def test_positions_are_down_sampled_per_vessel(settings: Settings) -> None:
    producer = FakeProducer()
    pipeline = AisPipeline(settings, producer)
    for seconds in (0, 10, 29, 31):
        pipeline.handle_event(event(TYPE1, T0 + timedelta(seconds=seconds)))
    assert producer.topics().count("ais.raw") == 4  # Bronze keeps every line
    assert producer.topics().count("ais.positions") == 2  # 0 s and 31 s
    assert pipeline.stats["positions_skipped"] == 2


def test_static_is_sent_once_until_it_changes(settings: Settings) -> None:
    producer = FakeProducer()
    pipeline = AisPipeline(settings, producer)
    pipeline.handle_event(event(TYPE5))
    pipeline.handle_event(event(TYPE5))
    assert producer.topics().count("ais.static") == 1
    assert producer.topics().count("ais.raw") == 4  # two parts per event


def test_events_without_nmea_or_undecodable_are_counted(settings: Settings) -> None:
    producer = FakeProducer()
    pipeline = AisPipeline(settings, producer)
    pipeline.handle_event({"time": T0.isoformat()})
    pipeline.handle_event(event("!AIVDM,1,1,,B,garbage,0*00"))
    assert pipeline.stats["events_without_nmea"] == 1
    assert pipeline.stats["decode_errors"] == 1
    assert producer.topics() == ["ais.raw"]  # the raw line is still archived


def test_full_local_queue_is_drained_then_retried(settings: Settings) -> None:
    producer = FakeProducer(full_once=True)
    AisPipeline(settings, producer).handle_event(event(TYPE1))
    assert producer.polls == 1 and producer.topics() == ["ais.raw", "ais.positions"]
