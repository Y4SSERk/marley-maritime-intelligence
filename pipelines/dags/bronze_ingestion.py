"""Daily Bronze ingestion: Frost weather, HAIS files and the raw AIS topic.

When the loads are done (even if one failed, e.g. Frost without a client ID), the BRONZE
dataset is updated, which starts the silver_gold DAG on whatever landed.

Tasks run one at a time (max_active_tasks=1): each starts its own Spark JVM in local mode,
and running them together would not fit the 16 GB laptop budget.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.utils.trigger_rule import TriggerRule
from marley_datasets import BRONZE

with DAG(
    dag_id="bronze_ingestion",
    description="Land Frost, HAIS and raw AIS into Bronze",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["ingestion", "bronze"],
) as dag:
    frost = BashOperator(
        task_id="frost_to_bronze",
        bash_command="python -m ingestion.frost_loader --date {{ ds }}",
    )
    hais = BashOperator(
        task_id="hais_to_bronze",
        bash_command="python -m ingestion.hais_loader",
    )
    ais_raw = BashOperator(
        task_id="ais_raw_topic_to_bronze",
        bash_command="python -m ingestion.ais_raw_to_bronze",
    )
    # Keeps the serving track table small; full history lives in Bronze.
    prune_positions = SQLExecuteQueryOperator(
        task_id="prune_serving_positions",
        conn_id="marley_postgres",
        sql="DELETE FROM serving.ais_positions WHERE ts < now() - interval '3 days';",
    )

    # Silver jobs read only rows that landed (watermarks), so one failed source does not block the rest.
    bronze_updated = BashOperator(
        task_id="bronze_updated",
        bash_command="echo 'Bronze loads finished'",
        trigger_rule=TriggerRule.ALL_DONE,
        outlets=[BRONZE],
    )

    [frost, hais, ais_raw] >> prune_positions >> bronze_updated
