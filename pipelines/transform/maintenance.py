"""Weekly lakehouse upkeep: GDPR retention, then compact small files and delete files no Delta version
still needs.

Retention (governance/gdpr/register.md): rows older than RETENTION_DAYS are deleted from the Bronze,
Silver and quarantine tables that hold vessel data (MMSI). VACUUM then removes their files once they
are older than RETAIN_DAYS, so a row is physically gone at most RETENTION_DAYS + RETAIN_DAYS + 7 days
after it was recorded. Gold is rebuilt daily from Silver, so it follows.

Every MERGE and overwrite leaves the replaced files in storage for time travel; without VACUUM
they are kept forever. Versions from the last RETAIN_DAYS stay readable, so a model trained in
that window can still be rebuilt from the Delta versions MLflow logged.

Usage:
  python -m transform.maintenance
"""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession

from ingestion.common.settings import Settings
from ingestion.common.spark import get_spark

log = logging.getLogger("maintenance")

LAYERS = ("bronze", "silver", "gold", "quarantine")
RETAIN_DAYS = 30
RETENTION_DAYS = 365
# Lake table -> its date column (string yyyy-MM-dd, date or timestamp). Quarantined batches carry _dq_at.
RETENTION = {
    "bronze/ais_raw": "ingest_date",
    "bronze/hais": "ingest_date",
    "bronze/frost_observations": "window_date",
    "bronze/frost_sources": "window_date",
    "silver/ais_positions": "ts_date",
    "silver/ais_eta_reports": "reported_at",
    "silver/voyages": "arrived_date",
    "silver/weather_observations": "obs_date",
    "quarantine/silver_ais_positions_rejected": "_rejected_at",
}


def delta_tables(spark: SparkSession, root: str) -> list[str]:
    """Paths of the Delta tables one level under each layer of ``root``."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    tables = []
    for layer in LAYERS:
        path = jvm.org.apache.hadoop.fs.Path(f"{root}/{layer}")
        fs = path.getFileSystem(conf)
        if not fs.exists(path):
            continue
        for status in fs.listStatus(path):
            if status.isDirectory() and fs.exists(jvm.org.apache.hadoop.fs.Path(status.getPath(), "_delta_log")):
                tables.append(f"{root}/{layer}/{status.getPath().getName()}")
    return tables


def purge(spark: SparkSession, path: str, column: str, days: int = RETENTION_DAYS) -> None:
    spark.sql(f"DELETE FROM delta.`{path}` WHERE CAST({column} AS DATE) < date_sub(current_date(), {days})")


def run(spark: SparkSession, settings: Settings) -> None:
    root = settings.lakehouse_uri
    tables = delta_tables(spark, root)
    for path in tables:
        name = path.removeprefix(f"{root}/")
        column = RETENTION.get(name) or ("_dq_at" if name.startswith("quarantine/") else None)
        if column:
            purge(spark, path, column)
            log.info("retention: removed rows older than %d days from %s", RETENTION_DAYS, name)
    for path in tables:
        spark.sql(f"OPTIMIZE delta.`{path}`")
        spark.sql(f"VACUUM delta.`{path}` RETAIN {RETAIN_DAYS * 24} HOURS")
        log.info("compacted and vacuumed %s", path)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = Settings.from_env()
    spark = get_spark("maintenance", settings)
    try:
        run(spark, settings)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
