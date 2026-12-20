"""Evaluation on the time-based test set (plain Python, unit-tested): MAE and RMSE in minutes for the
model and both baselines, overall and by distance band and weather condition. The median and 90th
percentile of the model's absolute error are reported too: MAE alone hides whether a few long waits
or a broad bias drive the error.

A baseline is compared with the model on the rows where the baseline exists (the AIS ETA is missing
when the crew never sent one), so each comparison uses the same rows for both.
"""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass

DISTANCE_BANDS = ((10, "0-10 nm"), (50, "10-50 nm"), (150, "50-150 nm"), (math.inf, "150+ nm"))
MIN_BASELINE_ROWS = 50  # fewer covered rows: the baseline is reported as unavailable, not compared


@dataclass(frozen=True)
class Row:
    actual: float  # minutes remaining (label)
    predicted: float
    dist_speed: float | None  # baseline 1: remaining distance / speed
    ais_eta: float | None  # baseline 2: crew-reported AIS ETA - ts
    remaining_nm: float
    weather: str


def mae(errors: list[float]) -> float | None:
    return sum(abs(e) for e in errors) / len(errors) if errors else None


def rmse(errors: list[float]) -> float | None:
    return math.sqrt(sum(e * e for e in errors) / len(errors)) if errors else None


def percentile(errors: list[float], q: float) -> float | None:
    """q-th percentile (0-100) of the absolute errors, linear interpolation between ranks."""
    if not errors:
        return None
    ordered = sorted(abs(e) for e in errors)
    rank = (len(ordered) - 1) * q / 100
    low = math.floor(rank)
    high = min(low + 1, len(ordered) - 1)
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


def distance_band(nm: float) -> str:
    return next(label for limit, label in DISTANCE_BANDS if nm < limit)


def _scores(rows: list[Row]) -> dict[str, float | int | None]:
    model = [r.predicted - r.actual for r in rows]
    dist = [r for r in rows if r.dist_speed is not None]
    ais = [r for r in rows if r.ais_eta is not None]
    return {
        "rows": len(rows),
        "mae_min": mae(model),
        "rmse_min": rmse(model),
        "median_ae_min": percentile(model, 50),
        "p90_ae_min": percentile(model, 90),
        "dist_speed_rows": len(dist),
        "dist_speed_mae_min": mae([r.dist_speed - r.actual for r in dist]),  # type: ignore[operator]
        "model_mae_on_dist_speed_rows_min": mae([r.predicted - r.actual for r in dist]),
        "ais_eta_rows": len(ais),
        "ais_eta_mae_min": mae([r.ais_eta - r.actual for r in ais]),  # type: ignore[operator]
        "model_mae_on_ais_eta_rows_min": mae([r.predicted - r.actual for r in ais]),
    }


def report(rows: Iterable[Row]) -> dict:
    rows = list(rows)
    by_band: dict[str, list[Row]] = defaultdict(list)
    by_weather: dict[str, list[Row]] = defaultdict(list)
    for r in rows:
        by_band[distance_band(r.remaining_nm)].append(r)
        by_weather[r.weather].append(r)
    overall = _scores(rows)
    return {
        "overall": overall,
        "by_distance_band": {label: _scores(by_band[label]) for _, label in DISTANCE_BANDS if by_band[label]},
        "by_weather": {k: _scores(v) for k, v in sorted(by_weather.items())},
        "beats_baselines": beats_baselines(overall),
    }


def beats_baselines(overall: dict) -> dict[str, bool | None]:
    """Per baseline: True / False, or None when it has too few rows to compare."""
    out: dict[str, bool | None] = {}
    for name in ("dist_speed", "ais_eta"):
        if overall[f"{name}_rows"] < MIN_BASELINE_ROWS:
            out[name] = None
        else:
            out[name] = overall[f"model_mae_on_{name}_rows_min"] < overall[f"{name}_mae_min"]
    return out


def is_champion(beats: dict[str, bool | None]) -> bool:
    """Serve the model only if it beats every baseline that can be measured (and at least one can)."""
    measured = [v for v in beats.values() if v is not None]
    return bool(measured) and all(measured)
