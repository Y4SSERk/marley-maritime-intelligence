"""The batch DAG imports and keeps its shape. Needs Airflow (run it in the Airflow image)."""

from pathlib import Path

import pytest

pytest.importorskip("airflow")


def test_marley_pipeline_dag_imports() -> None:
    from airflow.models import DagBag

    bag = DagBag(str(Path(__file__).parents[1] / "dags"), include_examples=False)
    assert bag.import_errors == {}
    dag = bag.dags["marley_pipeline"]  # get_dag() would also query the metadata database
    assert dag.task_dict["gold.gold_and_publish"].upstream_task_ids == {
        "silver.silver_voyages",
        "silver.silver_weather",
    }
    assert dag.task_dict["bronze.hais_topic_to_bronze"].upstream_task_ids == {
        "reference.load_kystinfo",
        "reference.reference_ready",
    }
    assert {"ml.train_model", "ml.no_retraining"} <= set(dag.task_dict)
