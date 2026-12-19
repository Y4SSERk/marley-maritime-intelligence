"""Scoring without Kafka or PostgreSQL: a fake context and a two-feature model file."""

import json
from pathlib import Path

import pytest

from stream_processor.context import Context, PortArea, Static, Station
from stream_processor.scorer import PREDICTION_SCHEMA, ModelFile, Scorer

NOW_MS = 1_796_000_000_000
MMSI = 257_000_000


class FakeContext(Context):
    def __init__(self) -> None:
        super().__init__("")
        self.static = {MMSI: Static(70, 120.0, 6.5, "NOBGO>BERGEN", NOW_MS + 3_600_000)}
        self.ports = {"NOBGO": PortArea("NOBGO", 60.395, 5.32, 2.0)}
        self.aliases = {"BERGEN": "NOBGO", "NOBGO": "NOBGO"}
        self.stations = [Station(60.38, 5.33, {"wind_speed": 12.0})]

    def refresh(self, now: float | None = None) -> None:  # no database
        pass


@pytest.fixture
def scorer(tmp_path: Path) -> Scorer:
    doc = {"name": "marley-eta", "version": "7", "features": ["remaining_nm", "wind_speed"], "trees": [
        {"weight": 1.0, "nodes": [[0, 10.0, 1, 2, 90.0], [-1, 0, -1, -1, 30.0], [-1, 0, -1, -1, 150.0]]},
        {"weight": 0.1, "nodes": [[1, 10.0, 1, 2, 0.0], [-1, 0, -1, -1, -50.0], [-1, 0, -1, -1, 50.0]]}]}  # fmt: skip
    path = tmp_path / "marley-eta.json"
    path.write_text(json.dumps(doc), encoding="utf-8")
    return Scorer(FakeContext(), ModelFile(path), interval_s=180)


def position(**changes: object) -> dict:
    return {"mmsi": MMSI, "ts": NOW_MS - 60_000, "lat": 60.6, "lon": 5.0, "sog": 12.0, "cog": 160.0,
            "nav_status": 0, **changes}  # fmt: skip


def test_scores_a_vessel_under_way_to_a_known_port(scorer: Scorer) -> None:
    out = scorer.score(position(), now_ms=NOW_MS)
    assert out is not None and out["schema"] == PREDICTION_SCHEMA
    p = out["payload"]
    assert p["destination_port_id"] == "NOBGO" and p["model_version"] == "7"
    assert p["minutes_remaining"] == pytest.approx(150.0 + 5.0 - 1.0)  # far tree + windy tree - position age
    assert p["eta_predicted"] == NOW_MS + int(p["minutes_remaining"] * 60_000)
    assert p["ais_eta"] == NOW_MS + 3_600_000
    factors = json.loads(p["factors"])
    assert factors["remaining distance"] == pytest.approx(60.0) and factors["wind speed"] == pytest.approx(5.0)
    assert {f["field"] for f in PREDICTION_SCHEMA["fields"]} == set(p)


def test_throttles_per_vessel(scorer: Scorer) -> None:
    assert scorer.score(position(), now_ms=NOW_MS) is not None
    assert scorer.score(position(), now_ms=NOW_MS + 60_000) is None
    assert scorer.score(position(), now_ms=NOW_MS + 181_000) is not None


@pytest.mark.parametrize(
    "changes",
    [{"sog": 0.1}, {"nav_status": 5}, {"lat": 60.395, "lon": 5.32}, {"mmsi": 258_000_000}],
    ids=["stopped", "moored", "in-port", "no-static"],
)
def test_skips_what_cannot_be_scored(scorer: Scorer, changes: dict) -> None:
    assert scorer.score(position(**changes), now_ms=NOW_MS) is None


def test_no_model_file_means_no_prediction(tmp_path: Path) -> None:
    scorer = Scorer(FakeContext(), ModelFile(tmp_path / "missing.json"))
    assert scorer.score(position(), now_ms=NOW_MS) is None


def test_counts_other_vessels_heading_to_the_port(scorer: Scorer) -> None:
    scorer.context.static[MMSI + 1] = scorer.context.static[MMSI]
    scorer.score(position(), now_ms=NOW_MS)
    assert scorer._others_heading("NOBGO", MMSI + 1, NOW_MS / 1000) == 1
    assert scorer._others_heading("NOBGO", MMSI, NOW_MS / 1000) == 0
