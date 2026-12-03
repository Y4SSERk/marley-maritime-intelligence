"""Silver -> Gold tables, then publish them to PostgreSQL for the API, Superset and Grafana.

  gold.port_arrivals        one row per arrival: voyage, vessel type, time dimensions and the
                            weather at the port when the vessel arrived (nearest Frost station)
  gold.port_arrivals_daily  arrivals, vessels, voyage and dwell time per port, day and vessel type
  gold.arrival_cube         Spark SQL CUBE over port x vessel type x month x weather (sql/arrival_cube.sql)
  serving.weather_latest    latest observation per Frost station and element

Gold is small, so every run rebuilds it from Silver (old versions stay in Delta time travel).
GDPR: leisure craft are left out of Gold unless GOLD_EXCLUDE_LEISURE=false.
The ETA feature table (Gold, owned by the ML workstream) is built from the same Silver tables.

Usage:
  python -m transform.gold
"""

from __future__ import annotations

import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from ingestion.common.settings import Settings
from ingestion.common.spark import get_spark, overwrite, read_delta, write_postgres
from quality import suites
from quality.gates import enforce, exit_on_gate_failure

from . import rules
from .silver_voyages import haversine_nm

log = logging.getLogger("gold")

CUBE_SQL = Path(__file__).with_name("sql") / "arrival_cube.sql"

SERVING_ARRIVAL_COLUMNS = [
    "port_id", "mmsi", "arrived_at", "voyage_id", "origin_port_id", "departed_at", "duration_min", "distance_nm",
    "dwell_min", "ship_type", "vessel_type", "length", "wind_speed", "weather_condition", "source",
]  # fmt: skip


@F.udf(T.StringType())
def vessel_type_udf(ship_type: int | None) -> str:
    return rules.vessel_type(ship_type)


@F.udf(T.StringType())
def weather_udf(wind: float | None) -> str:
    return rules.weather_condition(wind)


@F.udf(T.StringType())
def season_udf(month: int) -> str:
    return rules.season(month)


def port_stations(ports: DataFrame, stations: DataFrame) -> DataFrame:
    """Nearest Frost station to each port, if within MAX_STATION_DISTANCE_NM."""
    pairs = ports.select("port_id", F.col("lat").alias("p_lat"), F.col("lon").alias("p_lon")).crossJoin(
        F.broadcast(stations.where(F.col("lat").isNotNull()).select("station_id", "lat", "lon"))
    )
    pairs = pairs.withColumn("station_nm", haversine_nm(F.col("p_lat"), F.col("p_lon"), F.col("lat"), F.col("lon")))
    nearest = F.row_number().over(Window.partitionBy("port_id").orderBy("station_nm"))
    return (
        pairs.where(F.col("station_nm") <= rules.MAX_STATION_DISTANCE_NM)
        .withColumn("_rn", nearest)
        .where(F.col("_rn") == 1)
        .select("port_id", "station_id", "station_nm")
    )


def arrival_weather(arrivals: DataFrame, nearest: DataFrame, weather: DataFrame | None) -> DataFrame:
    """Wind speed at the port's station closest in time to each arrival (within WEATHER_MATCH_MIN)."""
    with_station = arrivals.join(F.broadcast(nearest), "port_id", "left")
    if weather is None:
        return with_station.withColumn("wind_speed", F.lit(None).cast("double"))
    wind = weather.where(F.col("element") == rules.WIND_ELEMENT).select(
        "station_id", F.col("observed_at").alias("w_at"), F.col("value").alias("w_value")
    )
    window_s = rules.WEATHER_MATCH_MIN * 60
    lag_s = F.abs(F.col("w_at").cast("double") - F.col("arrived_at").cast("double"))
    matched = with_station.join(
        wind,
        (with_station["station_id"] == wind["station_id"])
        & F.col("w_at").between(
            F.col("arrived_at") - F.expr(f"INTERVAL {rules.WEATHER_MATCH_MIN} MINUTES"),
            F.col("arrived_at") + F.expr(f"INTERVAL {rules.WEATHER_MATCH_MIN} MINUTES"),
        ),
        "left",
    ).drop(wind["station_id"])
    closest = F.row_number().over(Window.partitionBy("voyage_id").orderBy(lag_s.asc_nulls_last()))
    return (
        matched.withColumn("_rn", closest)
        .where(F.col("_rn") == 1)
        .withColumn("wind_speed", F.when(lag_s <= window_s, F.col("w_value")))
        .drop("_rn", "w_at", "w_value")
    )


def port_arrivals(spark: SparkSession, settings: Settings) -> DataFrame | None:
    voyages = read_delta(spark, settings.silver("voyages"))
    ports = read_delta(spark, settings.bronze("kystinfo_ports"))
    if voyages is None or ports is None:
        return None
    static = read_delta(spark, settings.silver("vessel_static"))
    stations = read_delta(spark, settings.silver("weather_stations"))
    weather = read_delta(spark, settings.silver("weather_observations"))

    vessels = (
        static.select("mmsi", "ship_type", "length", "draught")
        if static is not None
        else spark.createDataFrame([], "mmsi long, ship_type int, length double, draught double")
    )
    nearest = (
        port_stations(ports, stations)
        if stations is not None
        else spark.createDataFrame([], "port_id string, station_id string, station_nm double")
    )

    arrivals = voyages.join(vessels, "mmsi", "left").withColumn("vessel_type", vessel_type_udf("ship_type"))
    if settings.gold_exclude_leisure:
        arrivals = arrivals.where(~F.coalesce(F.col("ship_type").isin(*rules.LEISURE_SHIP_TYPES), F.lit(False)))
    arrivals = arrival_weather(arrivals, nearest, weather)
    month = F.month("arrived_at")
    return arrivals.join(F.broadcast(ports.select("port_id", F.col("name").alias("port_name"))), "port_id", "left").select(
        "voyage_id", "port_id", "port_name", "mmsi", "arrived_at", "origin_port_id", "departed_at", "duration_min",
        "distance_nm", "dwell_min", "n_positions", "ship_type", "vessel_type", "length", "draught", "station_id",
        "wind_speed", weather_udf("wind_speed").alias("weather_condition"), "source",
        F.to_date("arrived_at").alias("arrival_date"),
        F.date_format("arrived_at", "yyyy-MM").alias("arrival_month"),
        F.hour("arrived_at").alias("arrival_hour"),
        F.date_format("arrived_at", "E").alias("day_of_week"),
        season_udf(month).alias("season"),
    )  # fmt: skip


def daily(arrivals: DataFrame) -> DataFrame:
    return arrivals.groupBy("port_id", "port_name", "arrival_date", "vessel_type").agg(
        F.count("*").alias("arrivals"),
        F.countDistinct("mmsi").alias("vessels"),
        F.round(F.avg("duration_min"), 1).alias("avg_voyage_min"),
        F.round(F.avg("dwell_min"), 1).alias("avg_dwell_min"),
        F.round(F.avg("wind_speed"), 1).alias("avg_wind_speed"),
    )


def cube(spark: SparkSession, arrivals: DataFrame) -> DataFrame:
    arrivals.createOrReplaceTempView("port_arrivals")
    return spark.sql(CUBE_SQL.read_text(encoding="utf-8"))


def weather_latest(spark: SparkSession, settings: Settings) -> DataFrame | None:
    weather = read_delta(spark, settings.silver("weather_observations"))
    if weather is None:
        return None
    newest = F.row_number().over(Window.partitionBy("station_id", "element").orderBy(F.col("observed_at").desc()))
    return (
        weather.where(F.col("value").isNotNull() & F.col("lat").isNotNull())
        .withColumn("_rn", newest)
        .where(F.col("_rn") == 1)
        .select("station_id", "element", "observed_at", "value", "unit", "lat", "lon")
    )


def run(spark: SparkSession, settings: Settings, publish: bool = True) -> None:
    arrivals = port_arrivals(spark, settings)
    if arrivals is None:
        log.info("Need silver.voyages and bronze.kystinfo_ports first")
    else:
        arrivals = arrivals.persist()
        enforce(spark, settings, arrivals, "gold.port_arrivals", suites.gold_port_arrivals())
        overwrite(arrivals, settings.gold("port_arrivals"))
        per_day = daily(arrivals)
        overwrite(per_day, settings.gold("port_arrivals_daily"))
        olap = cube(spark, arrivals).persist()
        enforce(spark, settings, olap, "gold.arrival_cube", suites.gold_arrival_cube())
        overwrite(olap, settings.gold("arrival_cube"))
        if publish:
            write_postgres(arrivals.select(*SERVING_ARRIVAL_COLUMNS), settings, "serving.port_arrivals")
            write_postgres(per_day, settings, "serving.port_arrivals_daily")
            write_postgres(olap, settings, "serving.arrival_cube")
        log.info("Gold arrivals: %d rows, cube: %d cells", arrivals.count(), olap.count())
        olap.unpersist()
        arrivals.unpersist()

    latest = weather_latest(spark, settings)
    if latest is not None and publish:
        write_postgres(latest, settings, "serving.weather_latest")
        log.info("serving.weather_latest refreshed")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = Settings.from_env()
    spark = get_spark("gold", settings)
    try:
        with exit_on_gate_failure():
            run(spark, settings)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
