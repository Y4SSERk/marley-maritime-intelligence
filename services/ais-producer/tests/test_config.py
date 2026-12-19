import pytest

from ais_producer.config import (
    DEFAULT_STREAMS_ANONYMOUS,
    DEFAULT_STREAMS_TOKEN,
    MAX_STREAMS,
    Settings,
    area_sq_deg,
    parse_streams,
)


def test_parse_streams_splits_streams_and_boxes() -> None:
    streams = parse_streams("1,2,3,4;5,6,7,8|10,11,12,13")
    assert streams == [[(1, 2, 3, 4), (5, 6, 7, 8)], [(10, 11, 12, 13)]]


def test_parse_streams_ignores_blank_parts() -> None:
    assert parse_streams(" 1,2,3,4 ; |") == [[(1, 2, 3, 4)]]


def test_parse_streams_rejects_more_streams_than_open_waters_allows() -> None:
    with pytest.raises(ValueError, match="at most"):
        parse_streams("|".join(["1,2,3,4"] * (MAX_STREAMS + 1)))


@pytest.mark.parametrize("value", ["", "|", "1,2,3", "3,2,1,4"])
def test_parse_streams_rejects_bad_input(value: str) -> None:
    with pytest.raises(ValueError):
        parse_streams(value)


@pytest.mark.parametrize(
    ("value", "max_area_per_stream"),
    [(DEFAULT_STREAMS_TOKEN, 400), (DEFAULT_STREAMS_ANONYMOUS, 100)],
)
def test_defaults_fit_their_tier(value: str, max_area_per_stream: float) -> None:
    streams = parse_streams(value)
    assert len(streams) == MAX_STREAMS
    assert all(area_sq_deg(boxes) <= max_area_per_stream for boxes in streams)
    # Open Waters' docs don't say whether the area cap is per stream or per client, so fit the stricter reading.
    assert sum(area_sq_deg(boxes) for boxes in streams) <= max_area_per_stream


def test_token_default_boxes_do_not_overlap() -> None:
    boxes = [box for stream in parse_streams(DEFAULT_STREAMS_TOKEN) for box in stream]
    for i, a in enumerate(boxes):
        for b in boxes[i + 1 :]:
            overlap_lat = min(a[2], b[2]) - max(a[0], b[0])
            overlap_lon = min(a[3], b[3]) - max(a[1], b[1])
            assert overlap_lat <= 0 or overlap_lon <= 0, (a, b)


def test_default_streams_follow_the_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("OPENWATERS_STREAMS", raising=False)
    monkeypatch.delenv("OPENWATERS_TOKEN", raising=False)
    assert Settings.from_env().openwaters_streams == parse_streams(DEFAULT_STREAMS_ANONYMOUS)
    monkeypatch.setenv("OPENWATERS_TOKEN", "test-token")
    assert Settings.from_env().openwaters_streams == parse_streams(DEFAULT_STREAMS_TOKEN)
    monkeypatch.setenv("OPENWATERS_STREAMS", "1,2,3,4")
    assert Settings.from_env().openwaters_streams == [[(1, 2, 3, 4)]]
