"""Run from pipelines/: python -m pytest tests (needs pyproj, not Spark)."""

import json

import pytest

from ingestion import kystinfo


@pytest.fixture(scope="module")
def tables() -> dict[str, list[dict]]:
    return kystinfo.load_all()


def by_key(rows: list[dict], key: str) -> dict:
    return {row[key]: row for row in rows}


def test_source_epsg() -> None:
    assert kystinfo.source_epsg({"crs": {"properties": {"name": "urn:ogc:def:crs:EPSG::3575"}}}) == 3575
    assert kystinfo.source_epsg({"crs": {"properties": {"name": "EPSG:32633"}}}) == 32633
    assert kystinfo.source_epsg({}) == 4326


def test_row_counts(tables) -> None:
    assert len(tables["port_facilities"]) == 631
    assert len(tables["fairways"]) == 1140
    assert len(tables["anchorages"]) == 250
    assert len(tables["ports"]) == 253


def test_everything_is_reprojected_into_norwegian_waters(tables) -> None:
    for table, rows in tables.items():
        kystinfo.check_bounds(table, rows)


def test_bergen_port_is_centred_on_bergen(tables) -> None:
    bergen = by_key(tables["ports"], "port_id")["NOBGO"]
    assert bergen["name"] == "Bergen"
    assert kystinfo.haversine_nm(bergen["lat"], bergen["lon"], 60.395, 5.32) < 2
    assert kystinfo.PORT_RADIUS_MIN_NM <= bergen["radius_nm"] <= kystinfo.PORT_RADIUS_MAX_NM
    assert {"NOBGO", "NO BGO", "BERGEN"} <= set(bergen["aliases"])


def test_aliases_include_ascii_spellings(tables) -> None:
    ports = by_key(tables["ports"], "port_id")
    assert {"TROMSØ", "TROMSO", "TROMSOE"} <= set(ports["NOTOS"]["aliases"])
    assert {"ÅLESUND", "ALESUND", "AALESUND"} <= set(ports["NOAES"]["aliases"])


def test_facility_far_from_centre_stays_a_facility(tables) -> None:
    facility = by_key(tables["port_facilities"], "facility_id")["NOBGO-0001"]
    assert facility["port_id"] == "NOBGO"
    assert facility["harbour"] == "Storebø"
    assert "Container" in facility["functions"]
    assert facility["cruise"] is False


def test_fairways_and_anchorages(tables) -> None:
    assert {r["fairway_type"] for r in tables["fairways"]} == {"Hovedled", "Biled"}
    assert all(r["length_nm"] > 0 for r in tables["fairways"])
    assert {r["classification"] for r in tables["anchorages"]} == {1, 2, 3}
    ring = json.loads(tables["anchorages"][0]["geom"])["coordinates"][0]
    assert ring[0] == ring[-1]
    lon, lat = ring[0]
    assert 55 < lat < 82 and -12 < lon < 35  # GeoJSON order is [lon, lat]


def test_alias_shared_by_two_ports_is_dropped() -> None:
    facilities = [
        {"facility_id": "NOAAA-0001", "port_id": "NOAAA", "harbour": "Vika", "lat": 60.0, "lon": 5.0},
        {"facility_id": "NOBBB-0001", "port_id": "NOBBB", "harbour": "Vika", "lat": 61.0, "lon": 6.0},
        {"facility_id": "NOBBB-0002", "port_id": "NOBBB", "harbour": "Bby", "lat": 61.0, "lon": 6.01},
    ]
    ports = by_key(kystinfo.port_rows(facilities), "port_id")
    assert "VIKA" not in ports["NOAAA"]["aliases"] and "VIKA" not in ports["NOBBB"]["aliases"]
    assert {"NOAAA", "NO AAA"} <= set(ports["NOAAA"]["aliases"])
    assert "BBY" in ports["NOBBB"]["aliases"]


def test_line_length_one_degree_of_latitude_is_60_nm() -> None:
    assert kystinfo.line_length_nm([[5.0, 60.0], [5.0, 61.0]]) == pytest.approx(60.04, abs=0.05)
