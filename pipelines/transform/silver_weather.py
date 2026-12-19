"""Bronze Frost responses -> silver.weather_observations and silver.weather_stations.

Flattens the raw JSON-LD kept in Bronze into one row per station, element and time. When
Frost returns several series for the same element (other sensor level, time offset or
resolution), the main one is kept: offset PT0H, then the finest resolution, then the best
quality code. Incremental on Bronze ``fetched_at``: re-fetching a day updates its rows.

Usage:
  python -m transform.silver_weather
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from ingestion.common.settings import Settings
from ingestion.common.spark import get_spark, get_watermark, merge_new, overwrite, read_delta, set_watermark
from quality import suites
from quality.gates import GateFailed, enforce, exit_on_gate_failure

log = logging.getLogger("silver_weather")

OBSERVATIONS = T.StructType(
    [
        T.StructField(
            "data",
            T.ArrayType(
                T.StructType(
                    [
                        T.StructField("sourceId", T.StringType()),
                        T.StructField("referenceTime", T.StringType()),
                        T.StructField(
                            "observations",
                            T.ArrayType(
                                T.StructType(
                                    [
                                        T.StructField("elementId", T.StringType()),
                                        T.StructField("value", T.DoubleType()),
                                        T.StructField("unit", T.StringType()),
                                        T.StructField("timeOffset", T.StringType()),
                                        T.StructField("timeResolution", T.StringType()),
                                        T.StructField("qualityCode", T.IntegerType()),
                                        T.StructField("timeSeriesId", T.IntegerType()),
                                    ]
                                )
                            ),
                        ),
                    ]
                )
            ),
        )
    ]
)
SOURCES = T.StructType(
    [
        T.StructField(
            "data",
            T.ArrayType(
                T.StructType(
                    [
                        T.StructField("id", T.StringType()),
                        T.StructField("name", T.StringType()),
                        T.StructField("masl", T.DoubleType()),
                        T.StructField(
                            "geometry", T.StructType([T.StructField("coordinates", T.ArrayType(T.DoubleType()))])
                        ),
                    ]
                )
            ),
        )
    ]
)


def stations(sources: DataFrame) -> DataFrame:
    """Latest metadata per station from every stored /sources response."""
    rows = (
        sources.where(F.col("http_status") == 200)
        .select("fetched_at", F.explode(F.from_json("response_json", SOURCES)["data"]).alias("s"))
        .select(
            F.col("s.id").alias("station_id"),
            F.col("s.name").alias("name"),
            F.col("s.geometry.coordinates")[1].alias("lat"),
            F.col("s.geometry.coordinates")[0].alias("lon"),
            F.col("s.masl").alias("masl"),
            "fetched_at",
        )
    )
    newest = F.row_number().over(Window.partitionBy("station_id").orderBy(F.col("fetched_at").desc()))
    return rows.withColumn("_rn", newest).where(F.col("_rn") == 1).drop("_rn", "fetched_at")


def observations(responses: DataFrame, station_meta: DataFrame, loaded_at: datetime) -> DataFrame:
    rows = (
        responses.where(F.col("http_status") == 200)
        .select(F.explode(F.from_json("response_json", OBSERVATIONS)["data"]).alias("d"))
        .select(
            F.split(F.col("d.sourceId"), ":")[0].alias("station_id"),
            F.to_timestamp(F.col("d.referenceTime")).alias("observed_at"),
            F.explode("d.observations").alias("o"),
        )
        .select(
            "station_id",
            "observed_at",
            F.col("o.elementId").alias("element"),
            F.col("o.value").alias("value"),
            F.col("o.unit").alias("unit"),
            F.col("o.timeResolution").alias("time_resolution"),
            F.coalesce(F.col("o.timeOffset"), F.lit("PT0H")).alias("_offset"),
            F.coalesce(F.col("o.qualityCode"), F.lit(99)).alias("_quality"),
            F.coalesce(F.col("o.timeSeriesId"), F.lit(0)).alias("_series"),
        )
    )
    main_series = F.row_number().over(
        Window.partitionBy("station_id", "element", "observed_at").orderBy(
            (F.col("_offset") != "PT0H").cast("int"),
            F.length("time_resolution"),
            "time_resolution",
            "_quality",
            "_series",
        )
    )
    return (
        rows.withColumn("_rn", main_series)
        .where(F.col("_rn") == 1)
        .drop("_rn", "_offset", "_quality", "_series")
        .join(F.broadcast(station_meta.select("station_id", "lat", "lon")), "station_id", "left")
        .withColumn("obs_date", F.date_format("observed_at", "yyyy-MM-dd"))
        .withColumn("_loaded_at", F.lit(loaded_at))
    )


def run(spark: SparkSession, settings: Settings) -> None:
    sources = read_delta(spark, settings.bronze("frost_sources"))
    responses = read_delta(spark, settings.bronze("frost_observations"))
    if sources is None or responses is None:
        log.info("No Frost data in Bronze yet")
        return

    station_meta = stations(sources).persist()
    overwrite(station_meta, settings.silver("weather_stations"))

    watermark = get_watermark(spark, settings, "frost_observations")
    if watermark is not None:
        responses = responses.where(F.col("fetched_at") > F.lit(watermark))
    mark = responses.agg(F.max("fetched_at")).first()[0]
    if mark is None:
        log.info("No new Frost responses")
        return

    try:
        enforce(spark, settings, responses, "bronze.frost_observations", suites.bronze_frost_observations())
        loaded_at = datetime.now(UTC).replace(tzinfo=None)  # naive UTC, like Spark timestamps
        batch = observations(responses, station_meta, loaded_at).persist()
        enforce(spark, settings, batch, "silver.weather_observations", suites.silver_weather())
        merge_new(
            spark,
            batch,
            settings.silver("weather_observations"),
            ["station_id", "element", "observed_at"],
            partition_by="obs_date",
            update_if="NOT (s.value <=> t.value)",
        )
    except GateFailed:
        set_watermark(spark, settings, "frost_observations", mark)
        raise
    set_watermark(spark, settings, "frost_observations", mark)
    log.info("Silver weather updated")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = Settings.from_env()
    spark = get_spark("silver_weather", settings)
    try:
        with exit_on_gate_failure():
            run(spark, settings)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
