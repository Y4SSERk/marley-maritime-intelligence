"""Silver/Gold business rules (no Spark)."""

from transform import rules


def test_vessel_type_groups() -> None:
    assert rules.vessel_type(None) == "unknown"
    assert rules.vessel_type(0) == "unknown"
    assert rules.vessel_type(30) == "fishing"
    assert rules.vessel_type(37) == "leisure"
    assert rules.vessel_type(36) == "leisure"
    assert rules.vessel_type(45) == "high_speed"
    assert rules.vessel_type(52) == "service"
    assert rules.vessel_type(31) == "service"
    assert rules.vessel_type(60) == "passenger"
    assert rules.vessel_type(70) == "cargo"
    assert rules.vessel_type(84) == "tanker"
    assert rules.vessel_type(99) == "other"


def test_weather_condition_follows_beaufort() -> None:
    assert rules.weather_condition(None) == "unknown"
    assert rules.weather_condition(3.0) == "calm"
    assert rules.weather_condition(5.5) == "moderate"
    assert rules.weather_condition(12.0) == "strong"
    assert rules.weather_condition(25.0) == "gale"


def test_season() -> None:
    assert [rules.season(m) for m in (1, 4, 7, 10, 12)] == ["winter", "spring", "summer", "autumn", "winter"]


ALIASES = {"NOBGO": "NOBGO", "BERGEN": "NOBGO", "STAVANGER": "NOSVG", "NOSVG": "NOSVG", "TROMSO": "NOTOS"}


def test_destination_matching() -> None:
    assert rules.match_destination("BERGEN", ALIASES) == "NOBGO"
    assert rules.match_destination("  bergen ", ALIASES) == "NOBGO"
    assert rules.match_destination("NO BGO", ALIASES) == "NOBGO"
    assert rules.match_destination("NOSVG>NOBGO", ALIASES) == "NOBGO"  # last leg is the destination
    assert rules.match_destination("STAVANGER - BERGEN", ALIASES) == "NOBGO"
    assert rules.match_destination("BERGEN,NO", ALIASES) == "NOBGO"
    assert rules.match_destination("STAVANGER VIA HAUGESUND", ALIASES) == "NOSVG"
    assert rules.match_destination("FOR ORDERS", ALIASES) is None
    assert rules.match_destination(None, ALIASES) is None
