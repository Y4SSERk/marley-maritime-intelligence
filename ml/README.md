# ETA model — TODO

- **Model:** a GBTRegressor (Spark MLlib) trained on the Gold feature table.
- **Evaluation:** time-based split; MAE and RMSE in minutes, compared with the AIS ETA and distance ÷ speed baselines.
- **Registry:** register the model in MLflow (`http://mlflow:5000`, artifacts stored in `s3://mlflow`).

## Retraining contract (Airflow `eta_retraining` DAG)

The DAG runs after each Gold publish. It measures the rolling MAE of live predictions against
actual arrivals (`pipelines/monitoring/drift.py`, written to `serving.model_metrics`) and runs
`python -m ml.train` inside the Airflow container when the MAE exceeds the registered model's
test MAE by more than `ETA_DRIFT_TOLERANCE` (default 20 %), when no model is registered yet, or
when triggered with `{"force": true}`. To plug in:

- **Entry point:** a module `ml/train.py` (run as `python -m ml.train`, `PYTHONPATH` includes the repo
  root). Exit 0 on success. Spark: `from ingestion.common.spark import get_spark`; Gold/Silver paths:
  `Settings.from_env().gold(...)` / `.silver(...)`. Labels come from `silver.voyages` (see
  `pipelines/transform/README.md`).
- **Registry:** register the model as `marley-eta` (`MLFLOW_MODEL_NAME`) and set the alias `champion`
  (`MLFLOW_MODEL_ALIAS`) on the version to serve, only when it beats both baselines.
- **Reference metric:** log the test-set MAE in minutes as `test_mae_min` (`MLFLOW_REFERENCE_METRIC`)
  on the training run; drift is measured against it.
- The container already has `MLFLOW_TRACKING_URI`, `MLFLOW_S3_ENDPOINT_URL` and the MinIO credentials.
