# ETA model (FR-04, FR-05, FR-11)

One Spark MLlib `GBTRegressor` predicts the **minutes remaining** until a vessel under way reaches its destination
port. Training runs in the Airflow container (profile `batch`); live scoring runs in the stream processor
(profile `core`) from an exported copy of the model, without Spark.

| File | Role |
|---|---|
| [`features.py`](features.py) | The features, one definition for training and serving (plain Python) |
| [`dataset.py`](dataset.py) | Spark: Silver -> `gold.eta_features` (labels, features, weather join) behind a quality gate |
| [`train.py`](train.py) | Split, train, evaluate, log and register in MLflow, promote and export the champion |
| [`evaluate.py`](evaluate.py) | MAE / RMSE, both baselines, by distance band and weather |
| [`model.py`](model.py) | The exported trees: prediction and per-feature contributions (factors) |
| [`pyfunc.py`](pyfunc.py) | MLflow pyfunc wrapper, so the registered model also loads with `mlflow.pyfunc` |

## Data

**Labels.** `silver.voyages` holds one row per detected arrival. Every position of the vessel between departure
and arrival, while under way (SOG >= 0.5 kn, not anchored or moored) and outside the destination port, is a
candidate row; one row per vessel per 5 minutes is kept. Label = `arrived_at - ts` in minutes, at most 72 h.

**Features** (`gold.eta_features`, contract in `governance/contracts/gold_eta_features.yaml`):

| Group | Features |
|---|---|
| Voyage | remaining distance (great circle to the port), distance / speed, current speed, average speed and closing speed over the last hour, course deviation from the bearing to the port |
| Vessel | type group, length, draught |
| Weather (FR-04) | wind speed, direction, gusts, wave height, visibility at the nearest Frost station within 30 nm, same hour |
| Traffic | other vessels heading to the same port, arrivals at that port in the 7 days before |
| Time | hour, day of week, month (UTC) |

Elapsed time since departure is left out on purpose: live, a vessel is often first seen mid-voyage, so its
departure is unknown and the feature would differ between training and serving. Missing values use the sentinels
in `features.py` (Spark trees need numbers). Wave height and visibility stay missing until their Frost element IDs
are enabled in `pipelines/config/frost.yaml`.

**Baselines.** (1) distance / speed, and (2) the crew's AIS ETA: the latest one reported before the position,
sent at most 24 h before departure (`silver.ais_eta_reports`). HAIS CSV exports carry no ETA, so baseline 2 comes
from live AIS and NMEA HAIS; with fewer than 50 covered test rows it is reported as unavailable, not compared.

## Training

```bash
docker compose exec airflow python -m ml.train          # or trigger marley_pipeline with {"force": true}
```

1. Rebuild `gold.eta_features` (quality gate: keys, label and feature ranges, join coverage as warnings).
2. **Time-based split** by voyage: voyages arriving in the newest 20 % of time are the test set.
3. `GBTRegressor` (depth 6, 80 trees, step 0.1, subsampling 0.8, seed 42; `PARAMS` in `train.py`).
4. Evaluate on the test set: MAE and RMSE in minutes, each baseline on the rows where it exists, broken down by
   distance band (0-10, 10-50, 50-150, 150+ nm) and weather condition (Beaufort classes).
5. MLflow (http://localhost:5000, experiment `marley-eta`): parameters, row counts, the **Delta versions** of
   `gold.eta_features` and `silver.voyages` (reproducibility), metrics (`test_mae_min` is the drift reference),
   `evaluation.json`, `feature_importance.json`. The model is registered as `marley-eta`.
6. **Promotion:** only a version that beats every measurable baseline gets the alias `champion` and is exported to
   `data/models/marley-eta.json`. The export is checked to predict exactly what Spark predicts.

Exit codes: 0 trained, 1 not enough data (fewer than 20 voyages or 100 test rows), 2 quality gate failed.
Needs Silver first: run the `marley_pipeline` DAG (with the HAIS export or `pipelines/tools/generate_hais.py` files). Training on
live AIS alone needs a few days of positions; a HAIS backfill gives a real training set.

## Serving and explanation (FR-06, FR-11)

The stream processor (`services/stream-processor`) reloads `data/models/marley-eta.json` when it changes, so a new
champion goes live within a minute with no restart. It computes the same features with `features.py`, scores
with `model.py`, and publishes the prediction with its **factors**: the 5 features that moved the prediction most,
in minutes (tree-path contributions: base value + contributions = prediction). The map and the agent show them.

## Monitoring and retraining (FR-10)

The `ml` task group of `marley_pipeline` runs after each Gold publish. The Gold job matches live predictions
with actual arrivals (`gold.eta_reconciliation`, the Lambda reconciliation); `pipelines/monitoring/drift.py`
aggregates it, writes the rolling MAE to `serving.model_metrics` (Grafana) and runs
`python -m ml.train` when the MAE exceeds the champion's `test_mae_min` by more than `ETA_DRIFT_TOLERANCE`
(20 %), when no model is registered yet, or when triggered with `{"force": true}`.

## Tests

`uv run pytest ml/tests` (plain Python: features, exported trees, evaluation). The Spark side
(`gold.eta_features` on a synthetic voyage, and the JSON export of a toy GBT) runs with the other Spark tests in
the Airflow image (`make test-spark`) and in CI.
