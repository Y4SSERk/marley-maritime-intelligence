"""The whole MARLEY batch chain in one daily DAG: reference data -> Bronze -> Silver -> Gold -> ML.

  ensure_serving_schema   creates new serving tables and columns (infra/postgres/init, idempotent)
  reference               Kystinfo ports, facilities, fairways, anchorages: loaded when ref.ports is
                          empty, or on demand with {"reload_reference": true} after replacing the files
  bronze                  Frost weather (API), HAIS (hais.raw, streamed by Kafka Connect from
                          data/landing/hais) and live AIS (ais.raw) land in Bronze; weekly lake upkeep
                          and GDPR retention (transform.maintenance)
  silver                  positions, static data, weather, voyages and actual arrivals, behind
                          Great Expectations gates (a failed gate quarantines its batch)
  gold                    arrivals, daily aggregates, Spark SQL OLAP cube and the Lambda reconciliation
                          of live ETAs with actual arrivals; published to PostgreSQL
  ml                      rolling MAE of live ETAs -> serving.model_metrics; retrain (Spark MLlib GBT,
                          MLflow registry) on drift, when no model exists, or with {"force": true}

One task at a time (max_active_tasks=1): each Spark job starts its own JVM in local mode, and two
at once would not fit the 16 GB laptop budget. Silver reads only Bronze rows that are new since its
last run (watermarks), so one failed source does not block the rest of the chain.
Trigger with {"full_rebuild": true} to rebuild every voyage after a large HAIS backfill or a change
to the arrival rules (pipelines/transform/rules.py).
"""

from __future__ import annotations

import logging
import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.baseoperator import cross_downstream
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

log = logging.getLogger(__name__)

MODEL_NAME = os.getenv("MLFLOW_MODEL_NAME", "marley-eta")
MODEL_ALIAS = os.getenv("MLFLOW_MODEL_ALIAS", "champion")
REFERENCE_METRIC = os.getenv("MLFLOW_REFERENCE_METRIC", "test_mae_min")
CONN = "marley_postgres"


def reference_needed(params: dict, **_: object) -> str:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    (ports,) = PostgresHook(postgres_conn_id=CONN).get_first("SELECT count(*) FROM ref.ports")
    load = params.get("reload_reference") or not ports
    return "reference.load_kystinfo" if load else "reference.reference_ready"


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

    hook = PostgresHook(postgres_conn_id=CONN)
    count, mae, rmse, live_version = hook.get_first(drift.ACCURACY_SQL, parameters={"window_days": drift.WINDOW_DAYS})
    registered, version, reference = registered_reference()
    decision = drift.decide(int(count or 0), mae, reference, registered, force=bool(params.get("force")))
    log.info("ETA accuracy: %s predictions matched, MAE %s, RMSE %s -> %s", count, mae, rmse, decision.reason)
    hook.run(
        "INSERT INTO serving.model_metrics (computed_at, model_name, model_version, window_days, predictions, "
        "mae_min, rmse_min, reference_mae_min, drift, retrain_triggered) "
        "VALUES (now(), %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        parameters=(
            MODEL_NAME,
            live_version or version,
            drift.WINDOW_DAYS,
            int(count or 0),
            mae,
            rmse,
            reference,
            decision.drift,
            decision.retrain,
        ),
    )
    return "ml.train_model" if decision.retrain else "ml.no_retraining"


def spark_job(task_id: str, module: str, **kwargs: object) -> BashOperator:
    return BashOperator(task_id=task_id, bash_command=f"python -m {module}", **kwargs)


with DAG(
    dag_id="marley_pipeline",
    description="Reference data, Bronze, Silver, Gold (quality gates, OLAP cube, Lambda reconciliation), ETA model",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,  # one Spark JVM at a time (16 GB budget)
    template_searchpath=["/opt/marley/sql"],
    params={
        "full_rebuild": Param(False, type="boolean", description="Rebuild all voyages, not only changed days"),
        "force": Param(False, type="boolean", description="Retrain the ETA model even without drift"),
        "reload_reference": Param(False, type="boolean", description="Reload the Kystinfo reference layers"),
    },
    default_args={"retries": 0},
    tags=["marley", "medallion", "ml"],
) as dag:
    schema = SQLExecuteQueryOperator(
        task_id="ensure_serving_schema", conn_id=CONN, sql=["02-serving.sql", "03-batch.sql"]
    )

    with TaskGroup("reference") as reference:
        check = BranchPythonOperator(task_id="check_reference", python_callable=reference_needed)
        load = spark_job("load_kystinfo", "ingestion.kystinfo_loader")
        ready = EmptyOperator(task_id="reference_ready")
        check >> [load, ready]

    # After the reference branch (one side is skipped); a failed source does not block the others.
    after_branch = {
        "trigger_rule": TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    }
    with TaskGroup("bronze") as bronze:
        loads = [
            BashOperator(
                task_id="frost_to_bronze",
                bash_command="python -m ingestion.frost_loader --date {{ ds }}",
                **after_branch,
            ),
            spark_job("hais_topic_to_bronze", "ingestion.hais_loader", **after_branch),
            spark_job("ais_raw_topic_to_bronze", "ingestion.ais_raw_to_bronze", **after_branch),
        ]
        # Weekly (logical date: the day before Sunday), before Silver starts: OPTIMIZE, VACUUM, GDPR retention.
        maintenance = BashOperator(
            task_id="lake_maintenance",
            bash_command=(
                "{% if logical_date.weekday() == 5 %}python -m transform.maintenance"
                "{% else %}echo 'Lake maintenance runs once a week'{% endif %}"
            ),
            trigger_rule=TriggerRule.ALL_DONE,
        )
        loads >> maintenance

    with TaskGroup("silver") as silver:
        silver_ais = spark_job("silver_ais", "transform.silver_ais", trigger_rule=TriggerRule.ALL_DONE)
        silver_weather = spark_job("silver_weather", "transform.silver_weather", trigger_rule=TriggerRule.ALL_DONE)
        silver_voyages = BashOperator(
            task_id="silver_voyages",
            bash_command="python -m transform.silver_voyages {{ '--full' if params.full_rebuild else '' }}",
        )
        silver_ais >> silver_voyages

    with TaskGroup("gold") as gold_group:
        gold = spark_job("gold_and_publish", "transform.gold")

    with TaskGroup("ml") as ml:
        accuracy = BranchPythonOperator(
            task_id="measure_accuracy",
            python_callable=measure_accuracy,
            retries=1,
            retry_delay=timedelta(minutes=5),
        )
        train = spark_job("train_model", "ml.train", execution_timeout=timedelta(hours=2), retries=1)
        accuracy >> [train, EmptyOperator(task_id="no_retraining")]

    schema >> reference
    cross_downstream([load, ready], loads)
    maintenance >> [silver_ais, silver_weather]
    [silver_voyages, silver_weather] >> gold >> accuracy
