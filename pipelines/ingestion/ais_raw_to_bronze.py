"""Kafka topic ais.raw -> bronze.ais_raw (daily batch read of the live stream).

Reads everything after the highest offset already stored per partition, so each message
lands in Bronze once. If Kafka retention (3 days) deleted messages before a run, the
gap is logged by Spark and the job continues (failOnDataLoss=false).

Usage:
  python -m ingestion.ais_raw_to_bronze
"""

from __future__ import annotations

import json
import logging

from confluent_kafka.admin import AdminClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .common.settings import Settings
from .common.spark import append, delta_exists, get_spark

log = logging.getLogger("ais_raw_to_bronze")

TOPIC = "ais.raw"
TABLE = "ais_raw"
VALUE_SCHEMA = T.StructType(
    [
        T.StructField("received_at", T.StringType()),
        T.StructField("observed_at", T.StringType()),
        T.StructField("raw", T.StringType()),
        T.StructField("source", T.StringType()),  # Open Waters feed, e.g. barentswatch
        T.StructField("station", T.StringType()),
        T.StructField("license", T.StringType()),  # e.g. NLOD-2.0, kept for attribution
    ]
)


def topic_partitions(bootstrap: str, topic: str) -> list[int]:
    metadata = AdminClient({"bootstrap.servers": bootstrap}).list_topics(topic, timeout=15)
    info = metadata.topics.get(topic)
    if info is None or info.error is not None:
        raise RuntimeError(f"Topic {topic} not available: {info.error if info else 'missing'}")
    return sorted(info.partitions)


def next_offsets(topic: str, last: dict[int, int], partitions: list[int]) -> str:
    """Spark ``startingOffsets`` JSON: the offset after the last one stored, or -2 (earliest)
    for a partition never read. Spark needs an entry for every partition of the topic."""
    return json.dumps({topic: {str(p): (last[p] + 1 if p in last else -2) for p in partitions}})


def starting_offsets(spark: SparkSession, path: str, partitions: list[int]) -> str:
    if not delta_exists(spark, path):
        return "earliest"
    rows = (
        spark.read.format("delta")
        .load(path)
        .groupBy("kafka_partition")
        .agg(F.max("kafka_offset").alias("last"))
        .collect()
    )
    return next_offsets(TOPIC, {row["kafka_partition"]: row["last"] for row in rows}, partitions)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = Settings.from_env()
    partitions = topic_partitions(settings.kafka_bootstrap, TOPIC)

    spark = get_spark("ais_raw_to_bronze", settings)
    target = settings.bronze(TABLE)
    try:
        offsets = starting_offsets(spark, target, partitions)
        log.info("Reading %s from %s", TOPIC, offsets)
        batch = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
            .option("subscribe", TOPIC)
            .option("startingOffsets", offsets)
            .option("endingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load()
        )
        if batch.isEmpty():
            log.info("Nothing new on %s", TOPIC)
            return

        value = F.from_json(F.col("value").cast("string"), VALUE_SCHEMA)
        df = batch.select(
            value["raw"].alias("raw"),
            value["source"].alias("source"),
            value["station"].alias("station"),
            value["license"].alias("license"),
            F.to_timestamp(value["observed_at"]).alias("observed_at"),
            F.to_timestamp(value["received_at"]).alias("received_at"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("_ingested_at"),
            F.to_date("timestamp").cast("string").alias("ingest_date"),
        )
        append(df, target, partition_by="ingest_date")
        log.info("Appended new messages to bronze.%s", TABLE)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
