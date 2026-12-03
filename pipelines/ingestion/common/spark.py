"""Spark session in local mode with Delta Lake, MinIO (S3A), Kafka and PostgreSQL support."""

from __future__ import annotations

import os
import time

from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .settings import Settings

# Versions must match pyspark 3.5.3 (Scala 2.12, Hadoop 3.3.4). Downloaded once into ~/.ivy2.
SPARK_PACKAGES = ",".join(
    [
        "io.delta:delta-spark_2.12:3.2.1",
        "org.apache.hadoop:hadoop-aws:3.3.4",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
        "org.postgresql:postgresql:42.7.4",
    ]
)


def get_spark(app_name: str, settings: Settings) -> SparkSession:
    # Memory (16 GB laptop budget, see README "Memory budget"): in local mode the executor lives in
    # the driver JVM, so spark.driver.memory is the whole Spark heap. Python UDF workers (AIS decoding)
    # run beside it; spark.python.worker.memory makes them spill instead of growing.
    # Python UDF workers convert timestamps with the process time zone: make it UTC like Spark SQL.
    os.environ["TZ"] = "UTC"
    if hasattr(time, "tzset"):
        time.tzset()
    return (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.driver.maxResultSize", "512m")
        .config("spark.python.worker.memory", "256m")
        .config("spark.python.worker.reuse", "true")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "false")
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", settings.s3_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", settings.s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", settings.s3_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(settings.s3_endpoint.startswith("https")).lower())
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def read_delta(spark: SparkSession, path: str) -> DataFrame | None:
    """The Delta table at ``path``, or None if it was never written."""
    return spark.read.format("delta").load(path) if delta_exists(spark, path) else None


def delta_exists(spark: SparkSession, path: str) -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, path)


def append(df: DataFrame, path: str, partition_by: str | None = None) -> None:
    """Append to a Bronze table (append-only), allowing new columns to appear."""
    writer = df.write.format("delta").mode("append").option("mergeSchema", "true")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.save(path)


def replace_partition(spark: SparkSession, df: DataFrame, path: str, column: str, value: str) -> None:
    """Idempotent load: rewrite one partition so re-running a day does not duplicate rows.

    Older versions stay readable through Delta time travel.
    """
    if not delta_exists(spark, path):
        append(df, path, partition_by=column)
        return
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"{column} = '{value}'")
        .save(path)
    )


def merge_new(spark: SparkSession, df: DataFrame, path: str, keys: list[str], partition_by: str | None = None,
              update_if: str | None = None) -> None:
    """Upsert ``df`` into a Delta table on ``keys``: insert new rows; update existing ones only when
    ``update_if`` (a condition on t./s.) holds. Re-running the same batch changes nothing.

    When the table is partitioned, the partition values of the batch are added to the merge
    condition so Delta rewrites only those partitions.
    """
    from delta.tables import DeltaTable

    if not delta_exists(spark, path):
        append(df, path, partition_by=partition_by)
        return
    condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    if partition_by:
        values = [r[0] for r in df.select(partition_by).distinct().collect()]
        if not values:
            return
        listed = ", ".join("'" + str(v).replace("'", "''") + "'" for v in values)
        condition = f"t.{partition_by} IN ({listed}) AND {condition}"
    merge = DeltaTable.forPath(spark, path).alias("t").merge(df.alias("s"), condition)
    if update_if:
        merge = merge.whenMatchedUpdateAll(condition=update_if)
    merge.whenNotMatchedInsertAll().execute()


def overwrite(df: DataFrame, path: str, partition_by: str | None = None) -> None:
    """Full snapshot (Gold, reference): previous versions stay readable through Delta time travel."""
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.save(path)


# ---------------------------------------------------------------- watermarks

WATERMARK_SCHEMA = T.StructType(
    [T.StructField("name", T.StringType(), False), T.StructField("value", T.TimestampType(), False)]
)


def get_watermark(spark: SparkSession, settings: Settings, name: str) -> datetime | None:
    """Highest Bronze ``_ingested_at`` a Silver job has already processed for source ``name``."""
    table = read_delta(spark, settings.state("watermarks"))
    if table is None:
        return None
    row = table.where(F.col("name") == name).select("value").first()
    return row[0] if row else None


def set_watermark(spark: SparkSession, settings: Settings, name: str, value: datetime) -> None:
    df = spark.createDataFrame([(name, value)], WATERMARK_SCHEMA)
    merge_new(spark, df, settings.state("watermarks"), ["name"], update_if="s.value > t.value")


# ---------------------------------------------------------------- PostgreSQL (serving)


def write_postgres(df: DataFrame, settings: Settings, table: str, mode: str = "overwrite") -> None:
    """Write to a serving table. ``overwrite`` truncates (keeps the DDL from infra/postgres/init);
    stringtype=unspecified lets JSON strings land in jsonb columns."""
    writer = df.write.mode(mode)
    if mode == "overwrite":
        writer = writer.option("truncate", "true")
    writer.jdbc(settings.jdbc_url, table, properties={**settings.jdbc_properties, "stringtype": "unspecified"})
