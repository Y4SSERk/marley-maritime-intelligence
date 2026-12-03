import pytest

from app.geo import haversine_km, parse_bbox, sample_line


def test_haversine_oslo_bergen() -> None:
    assert haversine_km(59.9036, 10.7390, 60.3990, 5.3150) == pytest.approx(305, abs=5)


def test_sample_line_includes_endpoints() -> None:
    points = sample_line(60.0, 5.0, 61.0, 5.0, step_km=20)
    assert points[0] == (60.0, 5.0)
    assert points[-1] == (61.0, 5.0)
    assert len(points) == 7  # ~111 km / 20 km -> 6 steps


def test_parse_bbox() -> None:
    assert parse_bbox("4,57.5,31.5,71.5") == (4.0, 57.5, 31.5, 71.5)
    with pytest.raises(ValueError):
        parse_bbox("4,57.5,31.5")
    with pytest.raises(ValueError):
        parse_bbox("31.5,57.5,4,71.5")  # min > max
