"""NMEA decoding for Silver (pyais, no Spark)."""

from datetime import UTC, datetime

import pytest

pytest.importorskip("pyais")

from transform import ais_decode  # noqa: E402

# Public sample sentences (pyais test suite).
TYPE_1 = "!AIVDM,1,1,,B,15M67FC000G?ufbE`FepT@3n00Sa,0*5C"
TYPE_5 = [
    "!AIVDM,2,1,1,A,55?MbV02;H;s<HtKR20EHE:0@T4@Dn2222222216L961O5Gf0NSQEp6ClRp8,0*1C",
    "!AIVDM,2,2,1,A,88888888880,2*25",
]
NOW = datetime(2026, 12, 3, tzinfo=UTC)


def test_tag_block_and_time() -> None:
    tags, sentence = ais_decode.split_tag_block("\\s:2573135,c:1617235200*0A\\" + TYPE_1)
    assert tags == {"s": "2573135", "c": "1617235200"}
    assert sentence == TYPE_1
    assert ais_decode.tag_time(tags) == datetime(2021, 4, 1, tzinfo=UTC)
    assert ais_decode.tag_time({"c": "1617235200000"}) == datetime(2021, 4, 1, tzinfo=UTC)
    assert ais_decode.split_tag_block(TYPE_1) == ({}, TYPE_1)


def test_sentence_info() -> None:
    assert ais_decode.sentence_info(TYPE_1) == ais_decode.SentenceInfo(1, 1, "", "B")
    assert ais_decode.sentence_info(TYPE_5[1]) == ais_decode.SentenceInfo(2, 2, "1", "A")
    assert ais_decode.sentence_info("$GPGGA,123519,4807.038,N") is None
    assert ais_decode.sentence_info("garbage") is None


def test_decode_position() -> None:
    record = ais_decode.decode_message([TYPE_1], NOW)
    assert record is not None
    assert record["msg_type"] == 1
    assert record["mmsi"] == 366053209
    assert record["lat"] == pytest.approx(37.8024, abs=1e-3)
    assert record["lon"] == pytest.approx(-122.3418, abs=1e-3)
    assert record["name"] is None
    assert set(record) == set(ais_decode.RECORD_FIELDS)


def test_decode_static_multipart() -> None:
    record = ais_decode.decode_message(TYPE_5, NOW)
    assert record is not None
    assert record["msg_type"] == 5
    assert record["mmsi"] == 351759000
    assert record["name"] == "EVER DIADEM"
    assert record["ship_type"] == 70
    assert record["lat"] is None
    assert record["length"] and record["length"] > 100


def test_undecodable() -> None:
    assert ais_decode.decode_message(["!AIVDM,1,1,,B,???,0*00"], NOW) is None
    assert ais_decode.decode_message(TYPE_5[:1], NOW) is None  # incomplete multi-part


def test_infer_eta_picks_nearest_year() -> None:
    assert ais_decode.infer_eta(1, 2, 3, 4, NOW) == datetime(2027, 1, 2, 3, 4, tzinfo=UTC)
    assert ais_decode.infer_eta(11, 30, 12, 0, NOW) == datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    assert ais_decode.infer_eta(0, 0, 24, 60, NOW) is None
