"""Retrain the ETA model when its live accuracy degrades (FR-10, spec section 9).

Starts after each Gold publish (GOLD dataset), when fresh actual arrivals are in PostgreSQL:

  measure_accuracy   rolling MAE of live predictions vs actual arrivals -> serving.model_metrics,
                     then branch: retrain on drift (or when no model is registered yet)
  train_model        python -m ml.train: trains on Gold, evaluates against both baselines and
                     registers the new version in MLflow (contract in ml/README.md)
  no_retraining      nothing to do

Trigger with {"force": true} to retrain regardless of accuracy.
"""

from __future__ import annotations

import logging
import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from marley_datasets import GOLD

log = logging.getLogger(__name__)

MODEL_NAME = os.getenv("MLFLOW_MODEL_NAME", "marley-eta")
MODEL_ALIAS = os.getenv("MLFLOW_MODEL_ALIAS", "champion")
REFERENCE_METRIC = os.getenv("MLFLOW_REFERENCE_METRIC", "test_mae_min")


def registered_reference() -> tuple[bool, str | None, float | None]:
    """(model registered?, version, test MAE of the version behind the alias)."""
    from mlflow import MlflowClient
    from mlflow.exceptions import MlflowException

    client = MlflowClient()
    try:
        versions = client.search_model_versions(f"name = '{MODEL_NAME}'", max_results=1)
    except MlflowException:
        versions = []
    if not versions:
        return False, None, None
    try:
        version = client.get_model_version_by_alias(MODEL_NAME, MODEL_ALIAS)
    except MlflowException:  # no alias yet: use the newest version
        version = max(client.search_model_versions(f"name = '{MODEL_NAME}'"), key=lambda v: int(v.version))
    metric = client.get_run(version.run_id).data.metrics.get(REFERENCE_METRIC) if version.run_id else None
    return True, str(version.version), metric


def measure_accuracy(params: dict, **_: object) -> str:
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from monitoring import drift

    hook = PostgresHook(postgres_conn_id="marley_postgres")
    count, mae, rmse, live_version = hook.get_first(
        drift.ACCURACY_SQL, parameters={"window_days": drift.WINDOW_DAYS, "horizon_h": drift.MAX_HORIZON_H}
    )
    registered, version, reference = registered_reference()
    decision = drift.decide(int(count or 0), mae, reference, registered, force=bool(params.get("force")))
    log.info("ETA accuracy: %s predictions matched, MAE %s, RMSE %s -> %s", count, mae, rmse, decision.reason)

    hook.run(
        "INSERT INTO serving.model_metrics (computed_at, model_name, model_version, window_days, predictions, "
        "mae_min, rmse_min, reference_mae_min, drift, retrain_triggered) "
        "VALUES (now(), %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        parameters=(MODEL_NAME, live_version or version, drift.WINDOW_DAYS, int(count or 0), mae, rmse, reference,
                    decision.drift, decision.retrain),  # fmt: skip
    )
    return "train_model" if decision.retrain else "no_retraining"


with DAG(
    dag_id="eta_retraining",
    description="Measure live ETA accuracy against actual arrivals; retrain the model when it drifts",
    schedule=[GOLD],
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    params={"force": Param(False, type="boolean", description="Retrain even without drift")},
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["ml", "monitoring"],
) as dag:
    check = BranchPythonOperator(task_id="measure_accuracy", python_callable=measure_accuracy)
    train = BashOperator(
        task_id="train_model",
        bash_command="python -m ml.train",
        execution_timeout=timedelta(hours=2),
    )
    skip = EmptyOperator(task_id="no_retraining")
    check >> [train, skip]
