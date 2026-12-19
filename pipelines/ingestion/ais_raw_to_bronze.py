"""Kafka topic ais.raw -> bronze.ais_raw (daily batch read of the live stream).

Reads everything after the highest offset already stored per partition, so each message
lands in Bronze once. If Kafka retention (7 days) deleted messages before a run, the read
starts at the oldest message still there and the gap is logged.

Memory: the backlog is read in chunks of at most MAX_MESSAGES_PER_CHUNK messages, each appended
(one Delta commit) before the next is read, so a run after days of downtime needs no more memory
than a normal day. A crash between chunks loses nothing: the next run resumes after the last commit.

Usage:
  python -m ingestion.ais_raw_to_bronze
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .common.settings import Settings
from .common.spark import append, delta_exists, get_spark

log = logging.getLogger("ais_raw_to_bronze")

TOPIC = "ais.raw"
MAX_MESSAGES_PER_CHUNK = 500_000  # about one day of live AIS: fits the 1536m Spark heap with room to spare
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


def stored_offsets(spark: SparkSession, path: str) -> dict[int, int]:
    """Highest offset already in Bronze, per partition."""
    if not delta_exists(spark, path):
        return {}
    rows = spark.read.format("delta").load(path).groupBy("kafka_partition").agg(F.max("kafka_offset")).collect()
    return {row[0]: row[1] for row in rows}


def topic_bounds(bootstrap: str, topic: str, partitions: list[int]) -> dict[int, tuple[int, int]]:
    """(oldest offset still in Kafka, next offset to be written) per partition."""
    consumer = Consumer(
        {"bootstrap.servers": bootstrap, "group.id": "marley-bronze-bounds", "enable.auto.commit": False}
    )
    try:
        return {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=15) for p in partitions}
    finally:
        consumer.close()


def plan_chunks(
    stored: dict[int, int], bounds: dict[int, tuple[int, int]], max_messages: int = MAX_MESSAGES_PER_CHUNK
) -> list[dict[int, tuple[int, int]]]:
    """Offset ranges [start, end) per partition, at most ``max_messages`` messages per chunk.

    Each partition resumes after its last stored offset (or at the oldest message still in Kafka,
    if retention removed the next one). Partitions advance together so every chunk covers roughly
    the same time span on each of them.
    """
    position = {p: max(stored[p] + 1 if p in stored else low, low) for p, (low, _) in bounds.items()}
    per_partition = max(1, max_messages // max(1, len(bounds)))
    chunks = []
    while True:
        chunk = {}
        for p, (_, high) in sorted(bounds.items()):
            end = min(position[p] + per_partition, high)
            if end > position[p]:
                chunk[p] = (position[p], end)
                position[p] = end
        if not chunk:
            return chunks
        chunks.append(chunk)


def offsets_json(topic: str, offsets: dict[int, int], partitions: list[int], default: int) -> str:
    """Spark starting/endingOffsets: an entry for every partition of the topic (``default`` for the rest)."""
    return json.dumps({topic: {str(p): offsets.get(p, default) for p in partitions}})


def load_topic(
    settings: Settings,
    topic: str,
    table: str,
    to_bronze: Callable[[DataFrame], DataFrame],
    include_headers: bool = False,
) -> None:
    """Append every message of ``topic`` not yet in ``bronze.<table>``, chunk by chunk.

    Shared by ais.raw (this module) and hais.raw (hais_loader.py, written by Kafka Connect).
    """
    partitions = topic_partitions(settings.kafka_bootstrap, topic)
    spark = get_spark(f"{table}_to_bronze", settings)
    target = settings.bronze(table)
    try:
        bounds = topic_bounds(settings.kafka_bootstrap, topic, partitions)
        stored = stored_offsets(spark, target)
        lost = sum(max(0, low - stored[p] - 1) for p, (low, _) in bounds.items() if p in stored)
        if lost:
            log.warning("%d messages expired from Kafka before this run (retention) and are not in Bronze", lost)
        chunks = plan_chunks(stored, bounds)
        if not chunks:
            log.info("Nothing new on %s", topic)
            return
        for number, chunk in enumerate(chunks, 1):
            # A partition not in this chunk reads an empty range (start = end = its high offset).
            start = {p: r[0] for p, r in chunk.items()}
            end = {p: r[1] for p, r in chunk.items()}
            idle = {p: bounds[p][1] for p in partitions if p not in chunk}
            batch = (
                spark.read.format("kafka")
                .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
                .option("subscribe", topic)
                .option("startingOffsets", offsets_json(topic, {**idle, **start}, partitions, -2))
                .option("endingOffsets", offsets_json(topic, {**idle, **end}, partitions, -1))
                .option("failOnDataLoss", "false")
                .option("includeHeaders", str(include_headers).lower())
                .load()
            )
            append(to_bronze(batch), target, partition_by="ingest_date")
            log.info("Chunk %d/%d: appended %d messages", number, len(chunks), sum(e - s for s, e in chunk.values()))
    finally:
        spark.stop()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    load_topic(Settings.from_env(), TOPIC, TABLE, to_bronze)


def to_bronze(batch: DataFrame) -> DataFrame:
    value = F.from_json(F.col("value").cast("string"), VALUE_SCHEMA)
    return batch.select(
        value["raw"].alias("raw"),
        value["source"].alias("source"),
        value["station"].alias("station"),
        value["license"].alias("license"),
        F.to_timestamp(value["observed_at"]).alias("observed_at"),
        F.to_timestamp(value["received_at"]).alias("received_at"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("_ingested_at"),  # one value per chunk: Silver reads chunk by chunk
        F.to_date("timestamp").cast("string").alias("ingest_date"),
    )


if __name__ == "__main__":
    main()
