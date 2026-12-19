"""silver.ais_positions + port areas -> silver.voyages (one row per detected arrival).

Arrival detection (thresholds in rules.py):
  * A position is *in port P* when it lies inside P's main circle (ref port centre + radius_nm) or
    within FACILITY_RADIUS_NM of one of P's ISPS facilities (Kystinfo), and *stopped* when, in
    addition, it is slower than STOP_SPEED_KN (or reports no speed and is moored, nav status 5).
    A stop inside an anchorage area (Kystinfo) is waiting, not arriving: it never counts as stopped.
  * Consecutive positions in the same port form a *port visit*. A visit counts when the vessel
    stayed stopped in it for at least MIN_STOP_MIN minutes: this filters pilot pick-ups, slow
    passes through a harbour and single moored reports.
  * The vessel *arrived* at the first stopped position of a counted visit, provided it sailed
    to it: since its previous counted visit (or the start of the track) it was under way at sea,
    outside every port at UNDERWAY_SPEED_KN or more. A visit that starts the track (first
    position after a gap of more than MAX_GAP_H hours) has no known arrival time and is only
    used as an origin; a vessel drifting across the edge of a port circle never sails, so it
    never "arrives". The position before the vessel entered the port must also be at most
    MAX_ARRIVAL_GAP_MIN old: after a longer coverage gap the arrival time is unknown.
  * The voyage runs from the last stopped position of the previous counted visit (departure,
    origin port) to this arrival, if both lie in the same unbroken track. Distance is the sum of
    great-circle steps between positions.

Incremental: only arrivals on or after the earliest day with new positions are rebuilt,
reading VOYAGE_LOOKBACK_DAYS more days of positions so open voyages are seen whole.

Usage:
  python -m transform.silver_voyages          # incremental (watermark on silver positions)
  python -m transform.silver_voyages --full   # rebuild every voyage
"""

from __future__ import annotations

import argparse
import logging
from datetime import date, timedelta

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from ingestion.common.settings import Settings
from ingestion.common.spark import get_spark, get_watermark, overwrite, read_delta, set_watermark
from quality import suites
from quality.gates import GateFailed, enforce, exit_on_gate_failure

from . import marine, rules

log = logging.getLogger("silver_voyages")

EARTH_RADIUS_NM = 3440.065
ZONE_CELL_DEG = 0.1  # grid cell of the position-to-port join


def haversine_nm(lat1: Column, lon1: Column, lat2: Column, lon2: Column) -> Column:
    p1, p2 = F.radians(lat1), F.radians(lat2)
    a = F.pow(F.sin((p2 - p1) / 2), 2) + F.cos(p1) * F.cos(p2) * F.pow(F.sin(F.radians(lon2 - lon1) / 2), 2)
    return 2 * EARTH_RADIUS_NM * F.asin(F.sqrt(a))


def seconds(column: Column) -> Column:
    return column.cast("double")


def port_zones(ports: DataFrame, facilities: DataFrame | None) -> DataFrame:
    """Circles that make up each port's area: the main circle, plus one around each ISPS facility."""
    zones = ports.select("port_id", "lat", "lon", "radius_nm")
    if facilities is None:
        return zones
    known = ports.select("port_id")
    quays = facilities.join(known, "port_id").select(
        "port_id", "lat", "lon", F.lit(rules.FACILITY_RADIUS_NM).alias("radius_nm")
    )
    return zones.unionByName(quays)


def mark_anchored(tracked: DataFrame, anchorages: marine.Anchorages | None) -> DataFrame:
    """anchored: a slow position inside a port area and inside an anchorage polygon (waiting, not berthed)."""
    if anchorages is None or not len(anchorages):
        return tracked.withColumn("anchored", F.lit(False))

    @F.udf("boolean")
    def inside(lat: float, lon: float) -> bool:
        return anchorages.contains(lat, lon)

    candidate = F.col("port_id").isNotNull() & (F.coalesce(F.col("sog"), F.lit(0.0)) < rules.STOP_SPEED_KN)
    return tracked.withColumn("anchored", F.when(candidate, inside("lat", "lon")).otherwise(F.lit(False)))


def assign_ports(positions: DataFrame, ports: DataFrame) -> DataFrame:
    """Each position with the port whose zone contains it (nearest zone centre if several), else null.
    ``ports`` holds zones (port_id, lat, lon, radius_nm): see port_zones."""
    # Equi-join on grid cells: each zone is listed under every cell its bounding box touches, so a
    # position meets only the few zones of its own cell instead of all of them.
    d_lat = F.col("radius_nm") / 60  # 1 nm = 1 arc minute of latitude
    d_lon = F.col("radius_nm") / (60 * F.cos(F.radians("lat")))
    cell = lambda value, size: F.floor(value / size).cast("int")  # noqa: E731
    circles = F.broadcast(
        ports.select(
            "port_id",
            F.col("lat").alias("p_lat"),
            F.col("lon").alias("p_lon"),
            "radius_nm",
            F.explode(
                F.sequence(cell(F.col("lat") - d_lat, ZONE_CELL_DEG), cell(F.col("lat") + d_lat, ZONE_CELL_DEG))
            ).alias("cy"),
            cell(F.col("lon") - d_lon, ZONE_CELL_DEG).alias("_x0"),
            cell(F.col("lon") + d_lon, ZONE_CELL_DEG).alias("_x1"),
        )
        .withColumn("cx", F.explode(F.sequence("_x0", "_x1")))
        .drop("_x0", "_x1")
    )
    located = positions.withColumn("cy", cell(F.col("lat"), ZONE_CELL_DEG)).withColumn(
        "cx", cell(F.col("lon"), ZONE_CELL_DEG)
    )
    joined = located.join(circles, ["cy", "cx"], "left").withColumn(
        "dist_nm", haversine_nm(F.col("lat"), F.col("lon"), F.col("p_lat"), F.col("p_lon"))
    )
    inside = F.col("dist_nm") <= F.col("radius_nm")
    joined = joined.withColumn("port_id", F.when(inside, F.col("port_id"))).withColumn(
        "dist_nm", F.when(inside, F.col("dist_nm"))
    )
    # Keep one row per position: the nearest containing port first.
    best = Window.partitionBy("mmsi", "ts").orderBy(F.col("dist_nm").asc_nulls_last())
    return (
        joined.withColumn("_rn", F.row_number().over(best))
        .where(F.col("_rn") == 1)
        .select(*positions.columns, "port_id")
    )


def port_visits(tracked: DataFrame) -> DataFrame:
    """One row per run of consecutive positions inside the same port."""
    w = Window.partitionBy("mmsi").orderBy("ts")
    running = w.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    prev_ts = F.lag("ts").over(w)
    gap_break = prev_ts.isNull() | ((seconds(F.col("ts")) - seconds(prev_ts)) > rules.MAX_GAP_H * 3600)
    step = haversine_nm(F.lag("lat").over(w), F.lag("lon").over(w), F.col("lat"), F.col("lon"))
    state = F.coalesce(F.col("port_id"), F.lit("~sea"))

    steps = (
        tracked.withColumn("gap_break", gap_break)
        .withColumn("gap_s", seconds(F.col("ts")) - seconds(prev_ts))
        .withColumn("step_nm", F.when(F.col("gap_break"), 0.0).otherwise(F.coalesce(step, F.lit(0.0))))
        .withColumn("_state", state)
        .withColumn("_run_break", F.col("gap_break") | (F.col("_state") != F.lag("_state").over(w)))
        .withColumn("segment", F.sum(F.col("gap_break").cast("int")).over(running))
        .withColumn("run", F.sum(F.col("_run_break").cast("int")).over(running))
        .withColumn("cum_nm", F.sum("step_nm").over(running))
        .withColumn("idx", F.row_number().over(w))
        # Sailing positions so far, and their count when the current track began.
        .withColumn("_uw", (F.col("port_id").isNull() & (F.col("sog") >= rules.UNDERWAY_SPEED_KN)).cast("int"))
        .withColumn("cum_underway", F.sum("_uw").over(running))
        .withColumn(
            "track_underway0",
            F.last(F.when(F.col("gap_break"), F.col("cum_underway") - F.col("_uw")), ignorenulls=True).over(running),
        )
        .withColumn(
            "stopped",
            F.col("port_id").isNotNull()
            & ~F.coalesce(F.col("anchored"), F.lit(False))
            & (
                (F.col("sog") < rules.STOP_SPEED_KN)
                # no speed reported: trust a moored status (a stale one on a moving vessel is ignored)
                | (F.col("sog").isNull() & (F.col("nav_status") == rules.NAV_STATUS_MOORED))
            ),
        )
    )
    stop_ts = F.when(F.col("stopped"), F.col("ts"))
    return (
        steps.where(F.col("port_id").isNotNull())
        .groupBy("mmsi", "segment", "run")
        .agg(
            F.first("port_id").alias("port_id"),
            F.max(F.col("gap_break").cast("int")).alias("starts_track"),
            F.min("ts").alias("entered_port_at"),
            F.min_by("gap_s", F.col("ts")).alias("entry_gap_s"),  # time since the position before entering
            F.min(stop_ts).alias("first_stop"),
            F.max(stop_ts).alias("last_stop"),
            F.min("cum_underway").alias("cum_underway"),
            F.min("track_underway0").alias("track_underway0"),
            F.min_by("cum_nm", stop_ts).alias("cum_first_stop"),
            F.max_by("cum_nm", stop_ts).alias("cum_last_stop"),
            F.min_by("idx", stop_ts).alias("idx_first_stop"),
            F.max_by("idx", stop_ts).alias("idx_last_stop"),
            F.first("source").alias("source"),
        )
    )


def voyages(visits: DataFrame) -> DataFrame:
    stopped_min = (seconds(F.col("last_stop")) - seconds(F.col("first_stop"))) / 60
    counted = visits.where(F.col("first_stop").isNotNull() & (stopped_min >= rules.MIN_STOP_MIN))
    w = Window.partitionBy("mmsi", "segment").orderBy("first_stop")
    prev = {c: F.lag(c).over(w) for c in ("port_id", "last_stop", "cum_last_stop", "idx_last_stop", "cum_underway")}
    sailed = F.coalesce(F.col("cum_underway") - prev["cum_underway"], F.col("cum_underway") - F.col("track_underway0"))
    return (
        counted.select(
            "*",
            prev["port_id"].alias("origin_port_id"),
            prev["last_stop"].alias("departed_at"),
            (F.col("cum_first_stop") - prev["cum_last_stop"]).alias("distance_nm"),
            (F.col("idx_first_stop") - prev["idx_last_stop"]).cast("int").alias("n_positions"),
            sailed.alias("_sailed"),
        )
        # Sailed in, seen shortly before entering the port: the arrival time is known.
        .where((F.col("starts_track") == 0) & (F.col("_sailed") > 0))
        .where(F.col("entry_gap_s") <= rules.MAX_ARRIVAL_GAP_MIN * 60)
        .select(
            F.substring(F.sha2(F.concat_ws("|", "mmsi", F.col("first_stop").cast("string")), 256), 1, 32).alias(
                "voyage_id"
            ),
            "mmsi",
            "port_id",
            F.col("first_stop").alias("arrived_at"),
            "entered_port_at",
            F.col("last_stop").alias("left_at"),
            (stopped_min).alias("dwell_min"),
            "origin_port_id",
            "departed_at",
            ((seconds(F.col("first_stop")) - seconds(F.col("departed_at"))) / 60).alias("duration_min"),
            "distance_nm",
            "n_positions",
            "source",
            F.date_format("first_stop", "yyyy-MM-dd").alias("arrived_date"),
        )
    )


def load_anchorages(spark: SparkSession, settings: Settings) -> marine.Anchorages | None:
    table = read_delta(spark, settings.bronze("kystinfo_anchorages"))
    return None if table is None else marine.Anchorages(r["geom"] for r in table.select("geom").collect())


def changed_from(spark: SparkSession, settings: Settings, positions: DataFrame) -> tuple[date | None, object]:
    """Earliest day with positions loaded since the last run, and the new watermark."""
    watermark = get_watermark(spark, settings, "voyages")
    fresh = positions if watermark is None else positions.where(F.col("_loaded_at") > F.lit(watermark))
    row = fresh.agg(F.min("ts_date"), F.max("_loaded_at")).first()
    return (date.fromisoformat(row[0]) if row[0] else None), row[1]


def run(spark: SparkSession, settings: Settings, full: bool) -> None:
    positions = read_delta(spark, settings.silver("ais_positions"))
    ports = read_delta(spark, settings.bronze("kystinfo_ports"))
    facilities = read_delta(spark, settings.bronze("kystinfo_port_facilities"))
    anchorages = load_anchorages(spark, settings)
    if positions is None or ports is None:
        log.info("Need silver.ais_positions and bronze.kystinfo_ports (run the marley_pipeline DAG)")
        return

    since, mark = changed_from(spark, settings, positions)
    if since is None and not full:
        log.info("No new positions since the last run")
        return
    if not full:
        start = (since - timedelta(days=rules.VOYAGE_LOOKBACK_DAYS)).isoformat()
        positions = positions.where(F.col("ts_date") >= start)
        log.info("Rebuilding arrivals from %s (reading positions from %s)", since, start)

    tracked = assign_ports(
        positions.select("mmsi", "ts", "lat", "lon", "sog", "nav_status", "source"), port_zones(ports, facilities)
    )
    tracked = mark_anchored(tracked, anchorages)
    result = voyages(port_visits(tracked))
    if not full:
        result = result.where(F.col("arrived_date") >= since.isoformat())
    result = result.persist()

    try:
        enforce(spark, settings, result, "silver.voyages", suites.silver_voyages())
        target = settings.silver("voyages")
        if full or read_delta(spark, target) is None:
            overwrite(result, target)
        else:
            (
                result.write.format("delta")
                .mode("overwrite")
                .option("replaceWhere", f"arrived_date >= '{since.isoformat()}'")
                .save(target)
            )
    except GateFailed:
        if mark is not None:
            set_watermark(spark, settings, "voyages", mark)
        raise
    finally:
        result.unpersist()
    if mark is not None:
        set_watermark(spark, settings, "voyages", mark)
    log.info("silver.voyages updated")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--full", action="store_true", help="rebuild every voyage from all positions")
    args = parser.parse_args()
    settings = Settings.from_env()
    spark = get_spark("silver_voyages", settings)
    try:
        with exit_on_gate_failure():
            run(spark, settings, args.full)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
