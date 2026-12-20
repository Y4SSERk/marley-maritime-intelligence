"""Plain-Python parts of the ETA model: feature formulas, the exported tree model, the evaluation.
The Spark side (ml/dataset.py, ml/train.py) uses the same constants; run it in the Airflow image."""

import math
from datetime import UTC, datetime

import pytest

from ml import evaluate
from ml import features as fx
from ml.model import GbtModel

BERGEN = (60.395, 5.32)


def test_distance_and_bearing() -> None:
    assert fx.haversine_nm(60.0, 5.0, 61.0, 5.0) == pytest.approx(60.0, rel=0.01)  # 1 degree latitude ~ 60 nm
    assert fx.bearing_deg(60.0, 5.0, 61.0, 5.0) == pytest.approx(0.0, abs=1e-6)
    assert fx.bearing_deg(60.0, 5.0, 60.0, 4.0) == pytest.approx(270.0, abs=0.5)


def test_course_deviation_wraps_around_north() -> None:
    assert fx.course_deviation(350.0, 10.0) == pytest.approx(20.0)
    assert fx.course_deviation(180.0, 0.0) == pytest.approx(180.0)
    assert fx.course_deviation(None, 10.0) is None


def test_under_way_and_dist_speed() -> None:
    assert fx.is_under_way(10.0, 0) and not fx.is_under_way(10.0, 5) and not fx.is_under_way(0.2, 0)
    assert fx.dist_speed_min(20.0, 10.0) == pytest.approx(120.0)
    assert fx.dist_speed_min(20.0, 0.1) is None


def test_vector_uses_sentinels_in_model_order() -> None:
    x = fx.vector({"remaining_nm": 12.5, "closing_speed_1h": None, "wind_speed": float("nan")})
    assert len(x) == len(fx.FEATURES)
    assert x[fx.FEATURES.index("remaining_nm")] == 12.5
    assert x[fx.FEATURES.index("closing_speed_1h")] == fx.MISSING_CLOSING
    assert x[fx.FEATURES.index("wind_speed")] == fx.MISSING
    assert set(fx.LABELS) == set(fx.FEATURES)


def test_day_of_week_matches_spark_convention() -> None:
    assert fx.day_of_week(datetime(2026, 12, 7, tzinfo=UTC)) == 0  # Monday
    assert fx.day_of_week(datetime(2026, 12, 6, tzinfo=UTC)) == 6  # Sunday


def test_track_rolling_hour() -> None:
    track = fx.Track("NOBGO")
    assert track.add(0, 10.0, 30.0) == (10.0, None)  # no closing speed before 10 minutes of track
    avg, closing = track.add(1800, 12.0, 25.0)  # 5 nm closer in half an hour
    assert avg == pytest.approx(11.0) and closing == pytest.approx(10.0)
    avg, closing = track.add(5400, 14.0, 15.0)  # the first point left the hour
    assert avg == pytest.approx(13.0) and closing == pytest.approx(10.0)


def tree_doc() -> dict:
    # Two trees on 2 features. Tree 1: x0 <= 10 -> 100 else 300 (mean 200). Tree 2 (weight 0.5): x1 <= 0 -> -20 else 20.
    return {
        "name": "marley-eta",
        "version": "3",
        "features": ["remaining_nm", "sog"],
        "trees": [
            {"weight": 1.0, "nodes": [[0, 10.0, 1, 2, 200.0], [-1, 0, -1, -1, 100.0], [-1, 0, -1, -1, 300.0]]},
            {"weight": 0.5, "nodes": [[1, 0.0, 1, 2, 0.0], [-1, 0, -1, -1, -20.0], [-1, 0, -1, -1, 20.0]]},
        ],
    }


def test_ratio_model_scales_with_distance_speed() -> None:
    # One tree on dist_speed_min: the ratio is 1.5 for short trips, 1.1 for long ones; minutes = ratio x base.
    doc = {
        "features": ["dist_speed_min"],
        "target": "ratio_dist_speed",
        "trees": [{"weight": 1.0, "nodes": [[0, 60.0, 1, 2, 1.3], [-1, 0, -1, -1, 1.5], [-1, 0, -1, -1, 1.1]]}],
    }
    model = GbtModel(doc)
    assert model.predict([40.0]) == pytest.approx(60.0)
    assert model.predict([1200.0]) == pytest.approx(1320.0)  # far beyond any training split
    base, prediction, contributions = model.explain([1200.0])
    assert base + sum(contributions) == pytest.approx(prediction) == pytest.approx(1320.0)


def test_model_predicts_and_explains() -> None:
    model = GbtModel(tree_doc())
    assert model.predict([5.0, 1.0]) == pytest.approx(110.0)
    assert model.predict([50.0, -1.0]) == pytest.approx(290.0)
    base, prediction, contributions = model.explain([50.0, 1.0])
    assert prediction == pytest.approx(model.predict([50.0, 1.0])) == pytest.approx(310.0)
    assert base == pytest.approx(200.0)
    assert contributions == pytest.approx([100.0, 10.0])
    assert base + sum(contributions) == pytest.approx(prediction)


def rows(model_error: float, n: int = 60) -> list[evaluate.Row]:
    return [evaluate.Row(actual=100.0, predicted=100.0 + model_error, dist_speed=130.0,
                         ais_eta=160.0 if i % 2 else None, remaining_nm=5.0 + i * 3, weather="calm")
            for i in range(n)]  # fmt: skip


def test_report_compares_baselines_on_the_same_rows() -> None:
    report = evaluate.report(rows(10.0, n=200))
    overall = report["overall"]
    assert overall["mae_min"] == pytest.approx(10.0) and overall["rmse_min"] == pytest.approx(10.0)
    assert overall["dist_speed_mae_min"] == pytest.approx(30.0)
    assert overall["ais_eta_rows"] == 100 and overall["ais_eta_mae_min"] == pytest.approx(60.0)
    assert report["beats_baselines"] == {"dist_speed": True, "ais_eta": True}
    assert evaluate.is_champion(report["beats_baselines"])
    assert set(report["by_distance_band"]) == {"0-10 nm", "10-50 nm", "50-150 nm", "150+ nm"}


def test_percentiles_of_absolute_error() -> None:
    errors = [-40.0, 10.0, -20.0, 30.0, 0.0]  # absolute: 0, 10, 20, 30, 40
    assert evaluate.percentile(errors, 50) == pytest.approx(20.0)
    assert evaluate.percentile(errors, 90) == pytest.approx(36.0)
    assert evaluate.percentile([], 50) is None
    overall = evaluate.report(rows(10.0, n=200))["overall"]
    assert overall["median_ae_min"] == pytest.approx(10.0) and overall["p90_ae_min"] == pytest.approx(10.0)


def test_champion_rules() -> None:
    assert not evaluate.is_champion(evaluate.report(rows(40.0, n=200))["beats_baselines"])
    few = evaluate.report(rows(10.0, n=60))  # 30 AIS ETA rows < MIN_BASELINE_ROWS: not compared
    assert few["beats_baselines"]["ais_eta"] is None and evaluate.is_champion(few["beats_baselines"])
    assert not evaluate.is_champion({"dist_speed": None, "ais_eta": None})
    assert math.isinf(evaluate.DISTANCE_BANDS[-1][0])


def test_failed_alias_update_restores_the_previous_export(tmp_path) -> None:
    import json

    from ml.promote import promote

    path = tmp_path / "marley-eta.json"
    path.write_text(json.dumps({"version": "4"}), encoding="utf-8")

    def registry_down() -> None:
        raise ConnectionError("MLflow unreachable")

    with pytest.raises(ConnectionError):
        promote({"version": "5"}, path, registry_down)
    assert json.loads(path.read_text(encoding="utf-8")) == {"version": "4"}

    promote({"version": "5"}, path, lambda: None)
    assert json.loads(path.read_text(encoding="utf-8")) == {"version": "5"}

    first = tmp_path / "first.json"  # no previous champion: nothing is left behind
    with pytest.raises(ConnectionError):
        promote({"version": "1"}, first, registry_down)
    assert not first.exists()


def test_promotion_edge_cases(tmp_path, monkeypatch) -> None:
    import json

    from ml import promote as pm

    path = tmp_path / "marley-eta.json"

    def fails(error: BaseException):
        def call() -> None:
            raise error

        return call

    # The alias call failed but the registry took it (lost response): keep the new export, no error.
    path.write_text(json.dumps({"version": "4"}), encoding="utf-8")
    pm.promote({"version": "5"}, path, fails(TimeoutError("read timeout")), alias_moved=lambda: True)
    assert json.loads(path.read_text(encoding="utf-8")) == {"version": "5"}

    # Ctrl-C during the alias update still rolls back.
    with pytest.raises(KeyboardInterrupt):
        pm.promote({"version": "6"}, path, fails(KeyboardInterrupt()))
    assert json.loads(path.read_text(encoding="utf-8")) == {"version": "5"}

    # Another run wrote a newer export meanwhile: a failed promotion leaves it alone.
    def newer_then_fail() -> None:
        path.write_text(json.dumps({"version": "8"}), encoding="utf-8")
        raise ConnectionError("MLflow unreachable")

    with pytest.raises(ConnectionError):
        pm.promote({"version": "7"}, path, newer_then_fail)
    assert json.loads(path.read_text(encoding="utf-8")) == {"version": "8"}

    # The rollback itself fails: the alias error is what the caller sees.
    real_write = pm._write
    calls = []

    def write_once(p, text):
        calls.append(text)
        if len(calls) > 1:
            raise OSError("disk full")
        real_write(p, text)

    monkeypatch.setattr(pm, "_write", write_once)
    with pytest.raises(ConnectionError) as raised:
        pm.promote({"version": "9"}, path, fails(ConnectionError("MLflow unreachable")))
    assert isinstance(raised.value.__cause__, OSError)
    assert not list(tmp_path.glob("*.tmp"))


def test_promotion_interrupts_logs_and_temp_files(tmp_path, caplog) -> None:
    import json
    import logging

    from ml import promote as pm

    path = tmp_path / "marley-eta.json"
    path.write_text(json.dumps({"version": "4"}), encoding="utf-8")

    def registry_down() -> None:
        raise ConnectionError("MLflow unreachable")

    def interrupted_check() -> bool:
        raise KeyboardInterrupt

    # Ctrl-C while confirming the alias: the previous export is back before the interrupt propagates.
    with pytest.raises(KeyboardInterrupt):
        pm.promote({"version": "5"}, path, registry_down, alias_moved=interrupted_check)
    assert json.loads(path.read_text(encoding="utf-8")) == {"version": "4"}

    # A failed first promotion says the new export was removed, not restored.
    first = tmp_path / "first.json"
    caplog.clear()
    with caplog.at_level(logging.ERROR, logger="eta_promote"), pytest.raises(ConnectionError):
        pm.promote({"version": "1"}, first, registry_down)
    assert not first.exists()
    assert "removed the new export" in caplog.text and "restored" not in caplog.text

    # A write that cannot replace its target leaves no temporary file behind.
    blocked = tmp_path / "blocked"
    blocked.mkdir()
    (blocked / "keep").write_text("x", encoding="utf-8")
    with pytest.raises(OSError):
        pm._write(blocked, "{}")
    assert not list(tmp_path.glob(".*.tmp"))
