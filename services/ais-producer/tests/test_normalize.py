from datetime import UTC, datetime

import pytest

from ais_producer.config import DEFAULT_BBOXES, parse_bboxes
from ais_producer.normalize import (
    FragmentAssembler,
    decode_parts,
    event_parts,
    infer_eta,
    parse_event_time,
    position_record,
    split_tag_block,
    static_record,
)
from ais_producer.source import subscribe_frame

NOW = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)
TYPE1 = b"!AIVDM,1,1,,B,15NG6V0P01G?cFhE`R2IU?wn28R>,0*05"
TYPE5_PART1 = b"!AIVDM,2,1,1,A,55?MbV02;H;s<HtKR20EHE:0@T4@Dn2222222216L961O5Gf0NSQEp6ClRp8,0*1C"
TYPE5_PART2 = b"!AIVDM,2,2,1,A,88888888880,2*25"


def test_tag_block_timestamp_and_source() -> None:
    line = b"\\s:2573555,c:1764763200*0B\\" + TYPE1
    sentence = split_tag_block(line, NOW)
    assert sentence.body == TYPE1
    assert sentence.source == b"2573555"
    assert sentence.observed_at == datetime.fromtimestamp(1764763200, tz=UTC)


def test_line_without_tag_block_uses_now() -> None:
    sentence = split_tag_block(TYPE1, NOW)
    assert sentence.body == TYPE1
    assert sentence.observed_at == NOW


def test_single_part_position_is_decoded_and_cleaned() -> None:
    parts = FragmentAssembler().push(split_tag_block(TYPE1, NOW))
    assert parts is not None
    msg = decode_parts(parts)
    record = position_record(msg, NOW, NOW)
    assert record is not None
    assert record["mmsi"] == 367380120
    assert abs(record["lat"] - 37.806948) < 1e-6
    assert abs(record["lon"] - (-122.404333)) < 1e-6
    assert record["sog"] == 0.1
    assert record["cog"] == 245.2
    assert record["heading"] is None  # 511 = not available
    assert record["nav_status"] == 0
    assert record["msg_type"] == 1


def test_type5_static_record() -> None:
    assembler = FragmentAssembler()
    first = split_tag_block(TYPE5_PART1, NOW)
    assert assembler.push(first) is None
    parts = assembler.push(split_tag_block(TYPE5_PART2, NOW))
    assert parts is not None
    record = static_record(decode_parts(parts), NOW)
    assert record["mmsi"] == 351759000
    assert record["imo"] == 9134270
    assert record["name"] == "EVER DIADEM"
    assert record["ship_type"] == 70
    assert record["length"] == 295.0
    assert record["beam"] == 32.0
    assert record["draught"] == 12.2
    assert record["destination"] == "NEW YORK"
    expected_eta = datetime(2027, 5, 15, 14, 0, tzinfo=UTC)  # nearest to Dec 2026 is May 2027
    assert record["ais_eta"] == int(expected_eta.timestamp() * 1000)


def test_multi_part_waits_for_all_fragments() -> None:
    assembler = FragmentAssembler()
    first = split_tag_block(b"!AIVDM,2,1,3,B,AAAA,0*00", NOW)
    second = split_tag_block(b"!AIVDM,2,2,3,B,BBBB,2*00", NOW)
    assert assembler.push(first) is None
    assert assembler.push(second) == [first, second]


def test_non_ais_sentence_is_ignored() -> None:
    assert FragmentAssembler().push(split_tag_block(b"$GPGGA,1,2,3,4,5,6,7*00", NOW)) is None


def test_infer_eta_picks_nearest_year() -> None:
    assert infer_eta(1, 2, 8, 30, NOW) == datetime(2027, 1, 2, 8, 30, tzinfo=UTC)
    assert infer_eta(11, 30, 8, 30, NOW) == datetime(2026, 11, 30, 8, 30, tzinfo=UTC)


def test_infer_eta_not_available() -> None:
    assert infer_eta(0, 0, 24, 60, NOW) is None


# Open Waters v1 events, as received on 2026-12-03 (message bodies trimmed).
OW_STATIC_EVENT = {
    "type": "event",
    "time": "2026-12-03T10:21:41Z",
    "source": "barentswatch",
    "license": "NLOD-2.0",
    "station": "barentswatch/terra",
    "nmea": [
        "!AIVDM,2,1,3,A,53m;BsP2FASPhHd8001E@pDH`u8@00000000000t4`U784rdR8jmPCSQ0C;E,0*51",
        "!AIVDM,2,2,3,A,E3QH5UP0000,2*48",
    ],
    "mmsi": 257086190,
    "msg_type": "ShipStaticData",
}
OW_POSITION_EVENT = {
    "type": "event",
    "time": "2026-12-03T10:21:38.586930873Z",
    "source": "barentswatch",
    "station": "barentswatch/terra",
    "nmea": ["!AIVDM,1,1,,A,13oTJv00000GmFTRERP143c@0000,0*2B"],
    "mmsi": 259595000,
    "msg_type": "PositionReport",
}


def test_event_time_keeps_microseconds_of_nanosecond_timestamp() -> None:
    assert parse_event_time("2026-12-03T10:21:38.586930873Z", NOW) == datetime(
        2026, 12, 3, 10, 21, 38, 586930, tzinfo=UTC
    )
    assert parse_event_time("2026-12-03T10:21:41Z", NOW) == datetime(2026, 12, 3, 10, 21, 41, tzinfo=UTC)
    assert parse_event_time("not a time", NOW) == NOW
    assert parse_event_time(None, NOW) == NOW


def test_open_waters_position_event() -> None:
    parts = event_parts(OW_POSITION_EVENT, NOW)
    assert len(parts) == 1 and parts[0].source == b"barentswatch/terra"
    record = position_record(decode_parts(parts), parts[0].observed_at, NOW)
    assert record is not None
    assert record["mmsi"] == 259595000
    assert abs(record["lat"] - 60.0074667) < 1e-6
    assert abs(record["lon"] - 5.2065367) < 1e-6
    assert record["heading"] == 117
    assert record["ts"] == int(datetime(2026, 12, 3, 10, 21, 38, 586930, tzinfo=UTC).timestamp() * 1000)


def test_open_waters_multi_part_static_event() -> None:
    parts = event_parts(OW_STATIC_EVENT, NOW)
    assert len(parts) == 2
    record = static_record(decode_parts(parts), NOW)
    assert record["mmsi"] == 257086190
    assert record["imo"] == 9848376
    assert record["name"] == "UTNEFJORD"
    assert record["ship_type"] == 60
    assert record["length"] == 74.0
    assert record["beam"] == 15.0
    assert record["draught"] == 3.5
    assert record["destination"] == "KVANNDAL-UTNE VV"
    assert record["ais_eta"] == int(datetime(2027, 3, 21, 12, 34, tzinfo=UTC).timestamp() * 1000)


def test_event_without_nmea_has_no_parts() -> None:
    assert event_parts({"type": "event", "nmea": []}, NOW) == []


def test_bboxes_parse_and_default_fits_anonymous_area_limit() -> None:
    boxes = parse_bboxes(DEFAULT_BBOXES)
    assert len(boxes) == 4
    assert sum((b[2] - b[0]) * (b[3] - b[1]) for b in boxes) <= 100
    assert subscribe_frame([(58.8, 9.8, 60.0, 11.2)]) == '{"type": "subscribe", "bbox": [[58.8, 9.8, 60.0, 11.2]]}'


@pytest.mark.parametrize("value", ["", "1,2,3", "60,10,59,11"])
def test_invalid_bboxes_are_rejected(value: str) -> None:
    with pytest.raises(ValueError):
        parse_bboxes(value)
