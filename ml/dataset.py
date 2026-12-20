"""Silver -> gold.eta_features (FR-04): labelled training rows for the ETA model.

One row per vessel under way, every SAMPLE_S seconds, between the departure and the arrival of each
voyage in silver.voyages. When the departure is unknown (the vessel was first seen at sea), the track
starts UNKNOWN_DEPARTURE_H before the arrival, and never before the vessel's previous arrival. The label
is the minutes left until the actual arrival. Features follow ml/features.py (same formulas as live scoring).

Rows start after the voyage's last stop outside the destination port area (see leg_starts): a ferry
calling at a terminal that is not a reference port, a vessel waiting at an outer anchorage or a work
boat idling at sea is not yet sailing to the port, and its time there is not part of the ETA.

  track     positions of the voyage, rolling last hour for avg_sog_1h and closing_speed_1h
  vessel    silver.vessel_static (type, length, draught)
  weather   nearest Frost station within 30 nm of the position, observations of the same hour
  waters    distance to the nearest fairway; anchorages near the port (bronze.kystinfo_*)
  traffic   voyages in progress to the same port in that hour; arrivals there in the 7 days before
  baseline  latest crew-reported AIS ETA before ts, sent at most 24 h before departure
            (silver.ais_eta_reports), kept as ais_eta_min when it is a plausible forecast (see AIS_ETA_RANGE_MIN)

GDPR: leisure craft are left out, like the rest of Gold (GOLD_EXCLUDE_LEISURE).

Usage (normally called by ml.train in the same Spark session):
  python -m ml.dataset
"""

from __future__ import annotations

import logging
import math

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from ingestion.common.settings import Settings
from ingestion.common.spark import get_spark, overwrite, read_delta
from quality import suites
from quality.gates import enforce, exit_on_gate_failure
from transform import marine, rules
from transform.silver_voyages import haversine_nm

from . import features as fx

log = logging.getLogger("eta_features")

KEY = ["voyage_id", "ts"]
UNKNOWN_DEPARTURE_H = 12
REPORT_BEFORE_DEPARTURE_H = 24  # crews usually set destination and ETA in port, before leaving
# A crew ETA already in the past, or more than a week ahead, is a stale or default value the crew never updated,
# not a forecast: kept, it turns the baseline's MAE into weeks and makes "beats the AIS ETA" meaningless.
AIS_ETA_RANGE_MIN = (-30.0, 7 * 24 * 60.0)
# Grid for the station search: a cell is at least MAX_STATION_NM wide up to 82 deg N (Svalbard), so the
# 3 x 3 cells around a position hold every station within range and the join never pairs a row with all stations.
CELL_LAT = fx.MAX_STATION_NM / 60
CELL_LON = fx.MAX_STATION_NM / (60 * math.cos(math.radians(82)))


@F.udf(T.IntegerType())
def vessel_type_code_udf(ship_type: int | None) -> int:
    return fx.vessel_type_code(ship_type)


@F.udf(T.StringType())
def weather_udf(wind: float | None) -> str:
    return rules.weather_condition(wind)


def bearing_deg(lat1: Column, lon1: Column, lat2: Column, lon2: Column) -> Column:
    p1, p2, dl = F.radians(lat1), F.radians(lat2), F.radians(lon2 - lon1)
    x = F.sin(dl) * F.cos(p2)
    y = F.cos(p1) * F.sin(p2) - F.sin(p1) * F.cos(p2) * F.cos(dl)
    return F.pmod(F.degrees(F.atan2(x, y)) + 360, F.lit(360.0))


def course_deviation(cog: Column, bearing: Column) -> Column:
    d = F.pmod(F.abs(cog - bearing), F.lit(360.0))
    return F.when(d > 180, 360 - d).otherwise(d)


def leg_starts(track: DataFrame) -> DataFrame:
    """voyage_id -> leg_start: the end of the last stop outside the destination port area.

    ``track`` holds the positions of each voyage with remaining_nm and the port's radius_nm. A stop is
    a run of consecutive positions not under way (slower than UNDER_WAY_MIN_SOG, or at anchor, moored
    or aground) lasting at least rules.MIN_STOP_MIN, the same minimum as an arrival in silver_voyages;
    it is outside the port area when its mean distance to the port exceeds the radius. Waiting inside
    the port area stays in the label: that is how silver_voyages defines arriving (first stop at a berth).
    Voyages without such a stop have no row here.
    """
    w = Window.partitionBy("voyage_id").orderBy("ts")
    still = (F.coalesce(F.col("sog"), F.lit(0.0)) < fx.UNDER_WAY_MIN_SOG) | F.coalesce(
        F.col("nav_status").isin(*fx.STOPPED_NAV_STATUS), F.lit(False)
    )
    runs = (
        track.withColumn("_still", still)
        .withColumn("_new", F.coalesce(F.col("_still") != F.lag("_still").over(w), F.lit(True)).cast("int"))
        .withColumn("_run", F.sum("_new").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
        .where("_still")
        .groupBy("voyage_id", "_run")
        .agg(
            F.min("ts").alias("_from"),
            F.max("ts").alias("_to"),
            F.avg("remaining_nm").alias("_nm"),
            F.first("radius_nm").alias("_radius"),
        )
    )
    long_enough = F.col("_to").cast("double") - F.col("_from").cast("double") >= rules.MIN_STOP_MIN * 60
    return (
        runs.where(long_enough & (F.col("_nm") > F.col("_radius")))
        .groupBy("voyage_id")
        .agg(F.max("_to").alias("leg_start"))
    )


def track_rows(voyages: DataFrame, positions: DataFrame, ports: DataFrame) -> DataFrame:
    """Positions of each voyage with remaining distance and the rolling-hour features, sampled."""
    previous = F.lag("arrived_at").over(Window.partitionBy("mmsi").orderBy("arrived_at"))
    earliest = F.col("arrived_at") - F.expr(f"INTERVAL {UNKNOWN_DEPARTURE_H} HOURS")
    voyages = voyages.withColumn(
        "departed_at", F.coalesce("departed_at", F.greatest(earliest, F.coalesce(previous, earliest)))
    )
    v = voyages.join(
        F.broadcast(ports.select("port_id", F.col("lat").alias("port_lat"), F.col("lon").alias("port_lon"),
                                 "radius_nm")), "port_id")  # fmt: skip
    v = v.select(F.col("mmsi").alias("v_mmsi"), "voyage_id", "port_id", "departed_at", "arrived_at", "port_lat",
                 "port_lon", "radius_nm")  # fmt: skip
    first_day = v.agg(F.min("departed_at")).first()[0]
    if first_day is not None:
        positions = positions.where(F.col("ts_date") >= first_day.date().isoformat())
    p = positions.select("mmsi", "ts", "lat", "lon", "sog", "cog", "nav_status")
    track = p.join(v, (p["mmsi"] == v["v_mmsi"]) & p["ts"].between(v["departed_at"], v["arrived_at"])).drop("v_mmsi")

    t = F.col("ts").cast("long")
    hour = Window.partitionBy("voyage_id").orderBy(t).rangeBetween(-fx.WINDOW_S, 0)
    track = (
        track.withColumn("remaining_nm", haversine_nm(F.col("lat"), F.col("lon"), F.col("port_lat"), F.col("port_lon")))
        .withColumn("avg_sog_1h", F.avg("sog").over(hour))
        .withColumn("_t0", F.first(t).over(hour))
        .withColumn("_rem0", F.first("remaining_nm").over(hour))
        .withColumn("closing_speed_1h", F.when(t - F.col("_t0") >= fx.MIN_CLOSING_S,
                                               (F.col("_rem0") - F.col("remaining_nm")) / ((t - F.col("_t0")) / 3600)))
    )  # fmt: skip
    # Only the last leg: rows after the last stop outside the port area (see leg_starts).
    track = track.join(leg_starts(track), "voyage_id", "left").where(
        F.col("leg_start").isNull() | (F.col("ts") > F.col("leg_start"))
    )
    under_way = (F.col("sog") >= fx.UNDER_WAY_MIN_SOG) & (
        F.col("nav_status").isNull() | ~F.col("nav_status").isin(*fx.STOPPED_NAV_STATUS)
    )
    minutes = (F.col("arrived_at").cast("double") - F.col("ts").cast("double")) / 60
    first_in_slot = Window.partitionBy("voyage_id", F.floor(t / fx.SAMPLE_S)).orderBy("ts")
    bearing = bearing_deg(F.col("lat"), F.col("lon"), F.col("port_lat"), F.col("port_lon"))
    return (
        track.where(under_way & (F.col("remaining_nm") > F.col("radius_nm")))
        .withColumn("minutes_remaining", minutes)
        .where(F.col("minutes_remaining").between(0, fx.MAX_HORIZON_MIN))
        .withColumn("_rn", F.row_number().over(first_in_slot))
        .where(F.col("_rn") == 1)
        .select(
            "voyage_id", "mmsi", "port_id", "ts", "lat", "lon", "departed_at", "arrived_at", "minutes_remaining",
            "remaining_nm", (F.col("remaining_nm") / F.col("sog") * 60).alias("dist_speed_min"), "sog", "avg_sog_1h",
            "closing_speed_1h", course_deviation(F.col("cog"), bearing).alias("course_dev"),
            F.hour("ts").alias("hour"), F.pmod(F.dayofweek("ts") + 5, F.lit(7)).alias("day_of_week"),
            F.month("ts").alias("month"),
        )
    )  # fmt: skip


def add_weather(rows: DataFrame, stations: DataFrame | None, weather: DataFrame | None) -> DataFrame:
    """Observations of the position's nearest station (within 30 nm) in the hour of the position."""
    names = list(fx.WEATHER_ELEMENTS.values())
    if stations is None or weather is None:
        return rows.select("*", *[F.lit(None).cast("double").alias(n) for n in names])
    neighbours = F.array(*[F.struct(F.lit(a).alias("a"), F.lit(b).alias("b")) for a in (-1, 0, 1) for b in (-1, 0, 1)])
    grid = (
        stations.where(F.col("lat").isNotNull())
        .select("station_id", F.col("lat").alias("s_lat"), F.col("lon").alias("s_lon"), F.explode(neighbours).alias("_n"))
        .select("station_id", "s_lat", "s_lon", (F.floor(F.col("s_lat") / CELL_LAT) + F.col("_n.a")).alias("_clat"),
                (F.floor(F.col("s_lon") / CELL_LON) + F.col("_n.b")).alias("_clon"))
    )  # fmt: skip
    pairs = (
        rows.select(*KEY, "lat", "lon")
        .withColumn("_clat", F.floor(F.col("lat") / CELL_LAT))
        .withColumn("_clon", F.floor(F.col("lon") / CELL_LON))
        .join(F.broadcast(grid), ["_clat", "_clon"])
    )
    pairs = pairs.withColumn("_nm", haversine_nm(F.col("lat"), F.col("lon"), F.col("s_lat"), F.col("s_lon")))
    nearest = (
        pairs.where(F.col("_nm") <= fx.MAX_STATION_NM)
        .withColumn("_rn", F.row_number().over(Window.partitionBy(*KEY).orderBy("_nm")))
        .where(F.col("_rn") == 1)
        .select(*KEY, "station_id")
    )
    elements = list(fx.WEATHER_ELEMENTS)
    hourly = (
        weather.where(F.col("element").isin(elements) & F.col("value").isNotNull())
        .withColumn("w_hour", F.date_trunc("hour", "observed_at"))
        .groupBy("station_id", "w_hour")
        .pivot("element", elements)
        .avg("value")
        .select("station_id", "w_hour", *[F.col(f"`{e}`").alias(fx.WEATHER_ELEMENTS[e]) for e in elements])
    )
    return (
        rows.join(nearest, KEY, "left")
        .withColumn("w_hour", F.date_trunc("hour", "ts"))
        .join(hourly, ["station_id", "w_hour"], "left")
        .drop("station_id", "w_hour")
    )


def add_waters(spark: SparkSession, rows: DataFrame, ports: DataFrame, fairways: DataFrame | None,
               anchorages: DataFrame | None) -> DataFrame:  # fmt: skip
    """fairway_nm per position and port_anchorages per port, from the Kystinfo geometries (MISSING if absent)."""
    if fairways is None:
        rows = rows.withColumn("fairway_nm", F.lit(None).cast("double"))
    else:
        index = marine.Fairways(r[0] for r in fairways.select("geom").toLocalIterator())
        distance = F.udf(lambda lat, lon: index.distance_nm(lat, lon), T.DoubleType())
        rows = rows.withColumn("fairway_nm", distance("lat", "lon"))
    if anchorages is None:
        return rows.withColumn("port_anchorages", F.lit(None).cast("double"))
    areas = marine.Anchorages(r[0] for r in anchorages.select("geom").toLocalIterator())
    counts = [(r[0], float(areas.count_near(r[1], r[2]))) for r in ports.select("port_id", "lat", "lon").collect()]
    per_port = spark.createDataFrame(counts, "port_id string, port_anchorages double")
    return rows.join(F.broadcast(per_port), "port_id", "left")


def add_traffic(rows: DataFrame, voyages: DataFrame) -> DataFrame:
    """vessels_to_port: other voyages in progress to the port in that hour; port_arrivals_7d."""
    in_progress = (
        voyages.where(F.col("departed_at").isNotNull())
        .select("port_id", "mmsi", F.explode(F.sequence(F.date_trunc("hour", "departed_at"),
                                                         F.date_trunc("hour", "arrived_at"),
                                                         F.expr("INTERVAL 1 HOUR"))).alias("t_hour"))
        .groupBy("port_id", "t_hour")
        .agg(F.countDistinct("mmsi").alias("_n"))
    )  # fmt: skip
    daily = voyages.groupBy("port_id", F.to_date("arrived_at").alias("a_day")).agg(F.count("*").alias("_a"))
    days = rows.select("port_id", F.to_date("ts").alias("r_day")).distinct()
    week = (
        days.join(daily, (days["port_id"] == daily["port_id"])
                  & daily["a_day"].between(F.date_sub(days["r_day"], 7), F.date_sub(days["r_day"], 1)), "left")
        .groupBy(days["port_id"], days["r_day"])
        .agg(F.coalesce(F.sum("_a"), F.lit(0)).alias("port_arrivals_7d"))
    )  # fmt: skip
    return (
        rows.withColumn("t_hour", F.date_trunc("hour", "ts"))
        .join(in_progress, ["port_id", "t_hour"], "left")
        .withColumn("vessels_to_port", F.greatest(F.coalesce(F.col("_n"), F.lit(1)) - 1, F.lit(0)))
        .withColumn("r_day", F.to_date("ts"))
        .join(week, ["port_id", "r_day"], "left")
        .drop("t_hour", "_n", "r_day")
    )


def add_ais_eta(rows: DataFrame, reports: DataFrame | None, aliases: dict[str, str]) -> DataFrame:
    """Baseline 2: the latest AIS ETA the crew reported for this voyage's port, as minutes from ts.

    A report counts only when its destination names the port the voyage arrived at; ``aliases`` maps
    upper-case port names to port_id, as in Silver. An ETA outside AIS_ETA_RANGE_MIN of ts is left out.
    """
    if reports is None:
        return rows.withColumn("ais_eta_min", F.lit(None).cast("double"))
    spark = reports.sparkSession
    names = [r[0] for r in reports.select("destination").distinct().collect() if r[0] is not None]
    matched = [(name, rules.match_destination(name, aliases)) for name in names]
    destinations = spark.createDataFrame([m for m in matched if m[1]], "destination string, r_port string")
    r = reports.join(F.broadcast(destinations), "destination").select(
        F.col("mmsi").alias("r_mmsi"), "r_port", "reported_at", "ais_eta"
    )
    latest = (
        rows.select(*KEY, "mmsi", "port_id", "departed_at")
        .join(
            r,
            (F.col("mmsi") == F.col("r_mmsi"))
            & (F.col("port_id") == F.col("r_port"))
            & F.col("reported_at").between(
                F.col("departed_at") - F.expr(f"INTERVAL {REPORT_BEFORE_DEPARTURE_H} HOURS"), F.col("ts")
            ),
        )
        .groupBy(*KEY)
        .agg(F.max_by("ais_eta", "reported_at").alias("_ais_eta"))
    )
    minutes = (F.col("_ais_eta").cast("double") - F.col("ts").cast("double")) / 60
    lo, hi = AIS_ETA_RANGE_MIN
    plausible = F.when(minutes.between(lo, hi), minutes)
    return rows.join(latest, KEY, "left").withColumn("ais_eta_min", plausible).drop("_ais_eta")


def build(spark: SparkSession, settings: Settings) -> DataFrame | None:
    voyages = read_delta(spark, settings.silver("voyages"))
    positions = read_delta(spark, settings.silver("ais_positions"))
    ports = read_delta(spark, settings.bronze("kystinfo_ports"))
    if voyages is None or positions is None or ports is None:
        log.info(
            "Need silver.voyages, silver.ais_positions and bronze.kystinfo_ports (run the marley_pipeline DAG first)"
        )
        return None
    static = read_delta(spark, settings.silver("vessel_static"))
    vessels = (
        static.select("mmsi", "ship_type", "length", "draught")
        if static is not None
        else spark.createDataFrame([], "mmsi long, ship_type int, length double, draught double")
    )

    rows = track_rows(voyages, positions, ports).join(F.broadcast(vessels), "mmsi", "left")
    if settings.gold_exclude_leisure:
        rows = rows.where(~F.coalesce(F.col("ship_type").isin(*rules.LEISURE_SHIP_TYPES), F.lit(False)))
    rows = rows.withColumn("vessel_type", vessel_type_code_udf("ship_type")).drop("ship_type")
    rows = add_weather(rows, read_delta(spark, settings.silver("weather_stations")),
                       read_delta(spark, settings.silver("weather_observations")))  # fmt: skip
    rows = add_waters(spark, rows, ports, read_delta(spark, settings.bronze("kystinfo_fairways")),
                      read_delta(spark, settings.bronze("kystinfo_anchorages")))  # fmt: skip
    rows = add_traffic(rows, voyages)
    aliases = {alias: r["port_id"] for r in ports.select("port_id", "aliases").collect() for alias in r["aliases"]}
    rows = add_ais_eta(rows, read_delta(spark, settings.silver("ais_eta_reports")), aliases)
    return rows.select(
        "voyage_id", "mmsi", "port_id", "ts", "arrived_at", "minutes_remaining",
        *[F.col(n).cast("double").alias(n) for n in fx.FEATURES],
        "ais_eta_min", weather_udf("wind_speed").alias("weather_condition"),
    )  # fmt: skip


def run(spark: SparkSession, settings: Settings) -> bool:
    """Rebuild gold.eta_features behind its quality gate; False when the inputs are missing."""
    rows = build(spark, settings)
    if rows is None:
        return False
    rows = rows.persist()
    try:
        enforce(spark, settings, rows, "gold.eta_features", suites.gold_eta_features())
        overwrite(rows, settings.gold("eta_features"))
        log.info("gold.eta_features: %d rows", rows.count())
    finally:
        rows.unpersist()
    return True


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = Settings.from_env()
    spark = get_spark("eta_features", settings)
    try:
        with exit_on_gate_failure():
            run(spark, settings)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
