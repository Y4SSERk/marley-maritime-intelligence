"""Spark session in local mode with Delta Lake, MinIO (S3A), Kafka and PostgreSQL support."""

from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession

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
    return (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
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
