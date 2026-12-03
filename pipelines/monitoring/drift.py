"""Rolling ETA accuracy against actual arrivals, and the retraining decision (FR-10).

Each live prediction in serving.eta_predictions_history is matched to the vessel's first
actual arrival at the predicted port after the prediction (serving.port_arrivals, from Gold).
The rolling MAE over the last ``window_days`` is compared with the registered model's
test-set MAE: above reference x (1 + tolerance) is drift, and drift triggers retraining.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

WINDOW_DAYS = int(os.getenv("ETA_DRIFT_WINDOW_DAYS") or "7")
TOLERANCE = float(os.getenv("ETA_DRIFT_TOLERANCE") or "0.2")  # compose passes "" when unset
MIN_PREDICTIONS = int(os.getenv("ETA_DRIFT_MIN_PREDICTIONS") or "50")
MAX_HORIZON_H = 72  # a prediction more than this far before the arrival is not matched

# Parameters: window_days, horizon_h (psycopg2 named placeholders).
ACCURACY_SQL = """
WITH matched AS (
    SELECT DISTINCT ON (p.mmsi, p.predicted_at)
           p.model_version,
           p.minutes_remaining AS predicted_min,
           EXTRACT(EPOCH FROM (a.arrived_at - p.predicted_at)) / 60.0 AS actual_min
    FROM serving.eta_predictions_history p
    JOIN serving.port_arrivals a
      ON a.mmsi = p.mmsi
     AND a.port_id = p.destination_port_id
     AND a.arrived_at > p.predicted_at
     AND a.arrived_at <= p.predicted_at + make_interval(hours => %(horizon_h)s)
    WHERE p.predicted_at >= now() - make_interval(days => %(window_days)s)
      AND p.minutes_remaining IS NOT NULL
    ORDER BY p.mmsi, p.predicted_at, a.arrived_at
)
SELECT count(*),
       avg(abs(predicted_min - actual_min)),
       sqrt(avg((predicted_min - actual_min) ^ 2)),
       max(model_version)
FROM matched
"""


@dataclass(frozen=True)
class Decision:
    drift: bool
    retrain: bool
    reason: str


def decide(
    predictions: int,
    mae: float | None,
    reference_mae: float | None,
    model_registered: bool,
    force: bool = False,
    tolerance: float = TOLERANCE,
    min_predictions: int = MIN_PREDICTIONS,
) -> Decision:
    if force:
        return Decision(False, True, "forced by the DAG run parameter")
    if not model_registered:
        return Decision(False, True, "no registered model yet: train the first one")
    if predictions < min_predictions or mae is None:
        return Decision(False, False, f"only {predictions} predictions matched to arrivals (< {min_predictions})")
    if reference_mae is None:
        return Decision(False, False, "registered model has no reference test MAE to compare with")
    limit = reference_mae * (1 + tolerance)
    if mae > limit:
        return Decision(True, True, f"rolling MAE {mae:.1f} min > {limit:.1f} (reference {reference_mae:.1f})")
    return Decision(False, False, f"rolling MAE {mae:.1f} min within {limit:.1f} (reference {reference_mae:.1f})")
