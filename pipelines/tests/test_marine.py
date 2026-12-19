"""Kystinfo geometry helpers (transform/marine.py) on small hand-made shapes."""

import json

import pytest

from transform import marine

LINE = {"type": "LineString", "coordinates": [[5.0, 60.0], [5.2, 60.0]]}  # east-west at 60 N
SQUARE = [[5.0, 60.0], [5.1, 60.0], [5.1, 60.1], [5.0, 60.1], [5.0, 60.0]]
HOLE = [[5.04, 60.04], [5.06, 60.04], [5.06, 60.06], [5.04, 60.06], [5.04, 60.04]]


def test_fairway_distance_is_perpendicular_and_capped():
    fairways = marine.Fairways([json.dumps(LINE)], lat0=60.0)
    assert fairways.distance_nm(60.0, 5.1) == pytest.approx(0.0, abs=1e-9)
    assert fairways.distance_nm(60.05, 5.1) == pytest.approx(3.0, rel=1e-6)  # 0.05 deg lat = 3 nm
    assert fairways.distance_nm(62.0, 5.1) == marine.MAX_FAIRWAY_NM


def test_anchorage_contains_respects_holes():
    areas = marine.Anchorages([{"type": "Polygon", "coordinates": [SQUARE, HOLE]}])
    assert areas.contains(60.02, 5.02)
    assert not areas.contains(60.05, 5.05)  # inside the hole
    assert not areas.contains(60.2, 5.05)


def test_anchorages_counted_near_a_port():
    far = [[p[0] + 2, p[1]] for p in SQUARE]
    areas = marine.Anchorages([{"type": "MultiPolygon", "coordinates": [[SQUARE], [far]]}])
    assert len(areas) == 2
    assert areas.count_near(60.05, 5.05) == 1
