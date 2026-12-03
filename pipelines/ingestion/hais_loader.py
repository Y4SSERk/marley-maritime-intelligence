"""Kystverket historical AIS (HAIS) export files -> bronze.hais.

Drop export files into data/landing/hais/ (any sub-folders). Each file is loaded once:
files whose name is already in the table's _source_file column are skipped.

Bronze keeps every column as a string (format of the export is not fixed yet):
  HAIS_FORMAT=csv   -> one column per CSV header (names normalised to snake_case)
  HAIS_FORMAT=nmea  -> one column "raw" per NMEA line
Typing, cleaning and deduplication happen in Silver.

Usage:
  python -m ingestion.hais_loader
"""

from __future__ import annotations

import logging
import re
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .common.settings import Settings
from .common.spark import append, delta_exists, get_spark

log = logging.getLogger("hais_loader")

TABLE = "hais"


def landing_files(root: Path) -> list[Path]:
    return sorted(p for p in root.rglob("*") if p.is_file() and not p.name.startswith((".", "_")))


def loaded_files(spark: SparkSession, path: str) -> set[str]:
    if not delta_exists(spark, path):
        return set()
    rows = spark.read.format("delta").load(path).select("_source_file").distinct().collect()
    return {row["_source_file"] for row in rows}


def snake_case(columns: list[str]) -> list[str]:
    """Delta rejects spaces and some symbols in column names; also make names unique."""
    result: list[str] = []
    for i, name in enumerate(columns):
        clean = re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower() or f"col_{i}"
        while clean in result:
            clean = f"{clean}_{i}"
        result.append(clean)
    return result


def read_file(spark: SparkSession, settings: Settings, file: Path) -> DataFrame:
    if settings.hais_format == "nmea":
        return spark.read.text(str(file)).withColumnRenamed("value", "raw")
    if settings.hais_format == "csv":
        df = (
            spark.read.option("header", settings.hais_header)
            .option("sep", settings.hais_delimiter)
            .option("encoding", settings.hais_encoding)
            .option("inferSchema", "false")
            .option("mode", "PERMISSIVE")
            .csv(str(file))
        )
        return df.toDF(*snake_case(df.columns))
    raise ValueError(f"Unsupported HAIS_FORMAT: {settings.hais_format!r} (expected csv or nmea)")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = Settings.from_env()
    root = settings.landing_dir / "hais"
    root.mkdir(parents=True, exist_ok=True)

    files = landing_files(root)
    if not files:
        log.info("No files in %s", root)
        return

    spark = get_spark("hais_to_bronze", settings)
    target = settings.bronze(TABLE)
    try:
        done = loaded_files(spark, target)
        todo = [f for f in files if f.relative_to(root).as_posix() not in done]
        log.info("%d files in landing, %d new", len(files), len(todo))
        for file in todo:  # one commit per file: a crash never half-loads a file
            name = file.relative_to(root).as_posix()
            df = (
                read_file(spark, settings, file)
                .withColumn("_source_file", F.lit(name))
                .withColumn("_ingested_at", F.current_timestamp())
                .withColumn("ingest_date", F.current_date().cast("string"))
            )
            append(df, target, partition_by="ingest_date")
            log.info("Loaded %s", name)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
