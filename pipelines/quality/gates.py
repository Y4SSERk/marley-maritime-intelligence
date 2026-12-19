"""Run a Great Expectations suite on a Spark batch, record the result, quarantine failures.

    enforce(spark, settings, df, "silver.ais_positions", suites.silver_positions())

* Every expectation result goes to serving.dq_results, one summary row per gate run to
  serving.dq_runs (the quality dashboard reads both).
* A failed **critical** expectation fails the gate: the batch is written to
  quarantine/<table> (Delta, with _dq_run_id) instead of its target, and GateFailed is raised.
  The job then exits with code 2 (see ``exit_on_gate_failure``) so Airflow marks the task failed.
* A failed **warning** expectation (e.g. join coverage) is recorded but lets the batch through.

GX runs in ephemeral mode: suites live in quality/suites.py (versioned with the code),
nothing is written to a GX project directory.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ingestion.common.settings import Settings
from ingestion.common.spark import append, write_postgres

log = logging.getLogger("quality")

CRITICAL = "critical"
WARNING = "warning"
GATE_FAILED_EXIT_CODE = 2


@dataclass(frozen=True)
class Check:
    """One expectation and how much it matters. ``build`` creates a fresh GX expectation
    (a GX expectation object belongs to one suite, so it cannot be shared between runs)."""

    build: Callable[[], Any]
    severity: str = CRITICAL


@dataclass
class GateResult:
    run_id: str
    table: str
    rows: int
    success: bool
    results: list[dict[str, Any]]

    @property
    def failed(self) -> list[dict[str, Any]]:
        return [r for r in self.results if not r["success"]]


class GateFailed(RuntimeError):
    pass


RESULT_SCHEMA = T.StructType(
    [
        T.StructField("run_id", T.StringType(), False),
        T.StructField("checked_at", T.TimestampType(), False),
        T.StructField("layer", T.StringType(), False),
        T.StructField("table_name", T.StringType(), False),
        T.StructField("expectation", T.StringType(), False),
        T.StructField("column_name", T.StringType(), True),
        T.StructField("severity", T.StringType(), False),
        T.StructField("success", T.BooleanType(), False),
        T.StructField("element_count", T.LongType(), True),
        T.StructField("unexpected_count", T.LongType(), True),
        T.StructField("unexpected_percent", T.DoubleType(), True),
        T.StructField("details", T.StringType(), True),
    ]
)
RUN_SCHEMA = T.StructType(
    [
        T.StructField("run_id", T.StringType(), False),
        T.StructField("checked_at", T.TimestampType(), False),
        T.StructField("layer", T.StringType(), False),
        T.StructField("table_name", T.StringType(), False),
        T.StructField("row_count", T.LongType(), False),
        T.StructField("expectations", T.IntegerType(), False),
        T.StructField("failed_critical", T.IntegerType(), False),
        T.StructField("failed_warning", T.IntegerType(), False),
        T.StructField("success", T.BooleanType(), False),
        T.StructField("quarantine_path", T.StringType(), True),
    ]
)


def _validate(df: DataFrame, table: str, checks: list[Check]) -> list[dict[str, Any]]:
    import great_expectations as gx

    context = gx.get_context(mode="ephemeral")
    name = table.replace(".", "_")
    batch = (
        context.data_sources.add_spark(name=f"spark_{name}")
        .add_dataframe_asset(name=name)
        .add_batch_definition_whole_dataframe(name="batch")
        .get_batch(batch_parameters={"dataframe": df})
    )
    suite = context.suites.add(gx.ExpectationSuite(name=name))
    for check in checks:
        expectation = check.build()
        expectation.meta = {**(expectation.meta or {}), "severity": check.severity}
        suite.add_expectation(expectation)

    validation = batch.validate(suite, result_format="BASIC")
    results = []
    for check_result in validation.results:  # GX does not keep the suite order
        config = check_result.expectation_config
        severity = (config.meta or {}).get("severity", CRITICAL)
        kwargs = {k: v for k, v in dict(config.kwargs).items() if k != "batch_id"}
        outcome = check_result.result or {}
        results.append(
            {
                "expectation": config.type,
                "column_name": kwargs.get("column") or ",".join(kwargs.get("column_list") or []) or None,
                "severity": severity,
                "success": bool(check_result.success),
                "element_count": outcome.get("element_count"),
                "unexpected_count": outcome.get("unexpected_count"),
                "unexpected_percent": outcome.get("unexpected_percent"),
                "details": json.dumps({"kwargs": kwargs, "observed_value": outcome.get("observed_value")}, default=str),
            }
        )
    return results


def validate(df: DataFrame, table: str, checks: list[Check]) -> GateResult:
    """Validate without side effects (used by the tests)."""
    df = df.cache()
    try:
        rows = df.count()
        results = _validate(df, table, checks)
    finally:
        df.unpersist()
    success = all(r["success"] for r in results if r["severity"] == CRITICAL)
    return GateResult(uuid.uuid4().hex, table, rows, success, results)


def _record(spark: SparkSession, settings: Settings, result: GateResult, quarantine_path: str | None) -> None:
    layer = result.table.split(".")[0]
    now = datetime.now(UTC).replace(tzinfo=None)
    rows = [
        (
            result.run_id,
            now,
            layer,
            result.table,
            r["expectation"],
            r["column_name"],
            r["severity"],
            r["success"],
            r["element_count"],
            r["unexpected_count"],
            None if r["unexpected_percent"] is None else float(r["unexpected_percent"]),
            r["details"],
        )
        for r in result.results
    ]
    failed = result.failed
    run = (
        result.run_id,
        now,
        layer,
        result.table,
        result.rows,
        len(result.results),
        sum(r["severity"] == CRITICAL for r in failed),
        sum(r["severity"] == WARNING for r in failed),
        result.success,
        quarantine_path,
    )
    if os.getenv("DQ_RECORD_TO_POSTGRES", "true").lower() != "true":  # tests run without PostgreSQL
        return
    write_postgres(spark.createDataFrame(rows, RESULT_SCHEMA), settings, "serving.dq_results", mode="append")
    write_postgres(spark.createDataFrame([run], RUN_SCHEMA), settings, "serving.dq_runs", mode="append")


def enforce(spark: SparkSession, settings: Settings, df: DataFrame, table: str, checks: list[Check]) -> GateResult:
    """Validate ``df``; record the outcome; on failure quarantine the batch and raise GateFailed."""
    result = validate(df, table, checks)
    for r in result.failed:
        log.warning(
            "%s: %s %s failed (%s), %s of %s rows unexpected",
            table,
            r["severity"],
            r["expectation"],
            r["column_name"],
            r["unexpected_count"],
            r["element_count"],
        )
    quarantine_path = None
    if not result.success and result.rows:
        quarantine_path = settings.quarantine(table.replace(".", "_"))
        append(
            df.withColumn("_dq_run_id", F.lit(result.run_id)).withColumn("_dq_at", F.current_timestamp()),
            quarantine_path,
        )
    _record(spark, settings, result, quarantine_path)
    log.info(
        "Gate %s: %s (%d rows, %d expectations, run %s)",
        table,
        "PASSED" if result.success else "FAILED",
        result.rows,
        len(result.results),
        result.run_id,
    )
    if not result.success:
        raise GateFailed(
            f"Quality gate failed for {table}; batch quarantined at {quarantine_path} (run {result.run_id})"
        )
    return result


@contextmanager
def exit_on_gate_failure() -> Iterator[None]:
    """Turn GateFailed into a distinct exit code; other errors keep their traceback."""
    try:
        yield
    except GateFailed as error:
        log.error("%s", error)
        sys.exit(GATE_FAILED_EXIT_CODE)
