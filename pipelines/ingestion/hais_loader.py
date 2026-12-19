"""Kafka topic hais.raw -> bronze.hais (daily batch read, like ais.raw).

Kystverket historical AIS (HAIS) export files dropped into data/landing/hais/ are streamed into
hais.raw by Kafka Connect (SpoolDir source, infra/kafka/connectors/hais-files-source.json): one
record per line, with the file name and line number in the record headers. Connect moves each
finished file to data/landing/hais_done/ (or hais_error/), so a file is streamed once.

Bronze keeps every line as received (no parsing, no loss):
  raw            the line (a CSV row, the CSV header, or an NMEA sentence; HAIS_FORMAT tells Silver)
  _source_file   landing file name           _line   line number in that file (the header has the lowest)
  kafka_*        position in hais.raw, so each message lands once
Splitting CSV lines into columns, typing, cleaning and deduplication happen in Silver.

Usage:
  python -m ingestion.hais_loader
"""

from __future__ import annotations

import logging

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from .ais_raw_to_bronze import load_topic
from .common.settings import Settings

log = logging.getLogger("hais_loader")

TOPIC = "hais.raw"
TABLE = "hais"


def header(name: str) -> Column:
    """Value of the Kafka record header ``name`` (written by SpoolDir), as a string."""
    return F.expr(f"CAST(filter(headers, h -> h.key = '{name}')[0].value AS STRING)")


def to_bronze(batch: DataFrame) -> DataFrame:
    return batch.select(
        F.col("value").cast("string").alias("raw"),
        header("file.name").alias("_source_file"),
        header("file.offset").cast("long").alias("_line"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("_ingested_at"),  # one value per chunk: Silver reads chunk by chunk
        F.to_date("timestamp").cast("string").alias("ingest_date"),
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    load_topic(Settings.from_env(), TOPIC, TABLE, to_bronze, include_headers=True)


if __name__ == "__main__":
    main()
