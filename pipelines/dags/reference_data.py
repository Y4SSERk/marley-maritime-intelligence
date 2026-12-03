"""Manual-trigger DAG: reload the Kystinfo reference layers after replacing the files in
pipelines/reference/kystinfo (ports, port facilities, fairways, anchorages)."""

from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="reference_kystinfo",
    description="Load Kystinfo GeoJSON into bronze.kystinfo_* and ref.ports/port_facilities/fairways/anchorages",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    tags=["ingestion", "reference"],
) as dag:
    BashOperator(task_id="kystinfo_to_bronze_and_postgres", bash_command="python -m ingestion.kystinfo_loader")
