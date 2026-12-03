"""Bronze -> Silver -> Gold with Great Expectations gates, then publish Gold to PostgreSQL.

Starts when bronze_ingestion updates the BRONZE dataset (or by hand). Each Silver job reads
only the Bronze rows that are new since its last run, so the DAG needs no date parameter.

A failed quality gate quarantines its batch, records the result for the quality dashboard
(serving.dq_runs / dq_results) and fails the task with exit code 2; downstream tasks do not
run. No automatic retries: the watermark has already moved past a quarantined batch, so a
retry would silently succeed on an empty batch.

Trigger with {"full_rebuild": true} to rebuild every voyage, e.g. after a large HAIS backfill
or a change to the arrival rules (pipelines/transform/rules.py).
"""

from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from marley_datasets import BRONZE, GOLD

with DAG(
    dag_id="silver_gold",
    description="Silver positions, static data, weather and voyages; Gold arrivals, aggregates and OLAP cube",
    schedule=[BRONZE],
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,  # one Spark JVM at a time (16 GB budget)
    template_searchpath=["/opt/marley/sql"],
    params={"full_rebuild": Param(False, type="boolean", description="Rebuild all voyages, not only changed days")},
    default_args={"retries": 0},
    tags=["silver", "gold", "quality"],
) as dag:
    # Creates new serving tables and columns on a database initialised by an older version.
    schema = SQLExecuteQueryOperator(
        task_id="ensure_serving_schema",
        conn_id="marley_postgres",
        sql=["02-serving.sql", "03-batch.sql"],
    )
    silver_ais = BashOperator(task_id="silver_ais", bash_command="python -m transform.silver_ais")
    silver_weather = BashOperator(task_id="silver_weather", bash_command="python -m transform.silver_weather")
    silver_voyages = BashOperator(
        task_id="silver_voyages",
        bash_command="python -m transform.silver_voyages {{ '--full' if params.full_rebuild else '' }}",
    )
    gold = BashOperator(task_id="gold_and_publish", bash_command="python -m transform.gold", outlets=[GOLD])

    schema >> [silver_ais, silver_weather]
    silver_ais >> silver_voyages
    [silver_voyages, silver_weather] >> gold
