"""Bronze AIS (live ais_raw + HAIS) -> silver.ais_positions and silver.vessel_static.

Incremental: reads only Bronze rows ingested after the last run (watermark per source in
_state/watermarks), so a daily run touches one day of data and a HAIS backfill is picked up
whatever dates it covers. A large backlog is processed in rounds of at most MAX_ROWS_PER_ROUND
Bronze rows (whole ingest batches, oldest first), each committed with its watermark before the
next, so memory does not grow with the backlog and a crash resumes after the last round.

  1. Bronze gate (schema, completeness) on the new batch
  2. Decode NMEA (multi-part messages reassembled) or split HAIS CSV lines and map their columns
  3. Row rules (rules.py): invalid MMSI / position / speed / time -> quarantine/silver_ais_positions_rejected
  4. Deduplicate: one position per vessel per 30 s slot (also removes the same message heard twice)
  5. Silver gate, then merge into silver.ais_positions (partitioned by ts_date)
  6. Latest type 5 static data per vessel -> silver.vessel_static (destination matched to a port)
  7. Every distinct crew-reported ETA -> silver.ais_eta_reports (the AIS ETA baseline of the ETA model)

Usage:
  python -m transform.silver_ais
"""

from __future__ import annotations

import logging
import re
from datetime import UTC, datetime
from functools import reduce
from typing import Any

import yaml
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from ingestion.common.settings import PIPELINES_DIR, Settings
from ingestion.common.spark import append, get_spark, get_watermark, merge_new, read_delta, set_watermark
from quality import suites
from quality.gates import GateFailed, enforce, exit_on_gate_failure

from . import ais_decode, rules

log = logging.getLogger("silver_ais")

HAIS_CONFIG = PIPELINES_DIR / "config" / "hais.yaml"
MAX_ROWS_PER_ROUND = 600_000  # about one day of live AIS (ais_raw_to_bronze writes chunks of 500 000)
HAIS_FEED, HAIS_LICENSE = "kystverket-hais", "NLOD-2.0"

DECODED = T.StructType(
    [
        T.StructField("msg_type", T.IntegerType()),
        T.StructField("mmsi", T.LongType()),
        T.StructField("lat", T.DoubleType()),
        T.StructField("lon", T.DoubleType()),
        T.StructField("sog", T.DoubleType()),
        T.StructField("cog", T.DoubleType()),
        T.StructField("heading", T.IntegerType()),
        T.StructField("nav_status", T.IntegerType()),
        T.StructField("imo", T.LongType()),
        T.StructField("call_sign", T.StringType()),
        T.StructField("name", T.StringType()),
        T.StructField("ship_type", T.IntegerType()),
        T.StructField("length", T.DoubleType()),
        T.StructField("beam", T.DoubleType()),
        T.StructField("draught", T.DoubleType()),
        T.StructField("destination", T.StringType()),
        T.StructField("ais_eta", T.TimestampType()),
    ]
)
POSITION_COLUMNS = [
    "mmsi",
    "ts",
    "lat",
    "lon",
    "sog",
    "cog",
    "heading",
    "nav_status",
    "msg_type",
    "source",
    "feed",
    "license",
]
STATIC_COLUMNS = [
    "mmsi",
    "imo",
    "call_sign",
    "name",
    "ship_type",
    "length",
    "beam",
    "draught",
    "destination",
    "ais_eta",
    "updated_at",
    "source",
]


@F.udf(DECODED)
def decode_udf(parts: list[str], observed_at: datetime | None) -> dict[str, Any] | None:
    when = observed_at.replace(tzinfo=UTC) if observed_at else None
    return ais_decode.decode_message(list(parts), when)


@F.udf(T.StringType())
def vessel_type_udf(ship_type: int | None) -> str:
    return rules.vessel_type(ship_type)


# ---------------------------------------------------------------- live: bronze.ais_raw


def decode_raw(batch: DataFrame) -> DataFrame:
    """One row per decoded AIS message: DECODED fields + ts, feed, license."""
    sentence = F.regexp_replace("raw", r"^\\[^\\]*\\", "")
    fields = F.split(sentence, ",")
    parsed = (
        batch.where(F.size(fields) >= 7)
        .where(fields[0].rlike(r"^[!$][A-Z]{2}VD[MO]$"))
        .select(
            "raw",
            "observed_at",
            "source",
            "station",
            "license",
            "kafka_partition",
            "kafka_offset",
            fields[1].cast("int").alias("part_count"),
            fields[2].cast("int").alias("part_number"),
            fields[3].alias("seq_id"),
            fields[4].alias("channel"),
        )
    )
    single = parsed.where(F.col("part_count") == 1).select(
        F.array("raw").alias("parts"), "observed_at", "source", "license"
    )
    # The producer writes the parts of one Open Waters event one after the other, so part n of a
    # message sits at offset (offset of part 1) + n - 1 in the same partition.
    multi = (
        parsed.where(F.col("part_count") > 1)
        .withColumn("first_offset", F.col("kafka_offset") - F.col("part_number") + 1)
        .groupBy("kafka_partition", "first_offset", "seq_id", "part_count", "observed_at", "source")
        .agg(
            F.array_sort(F.collect_set(F.struct("part_number", "raw"))).alias("sorted"),
            F.first("license").alias("license"),
        )
        .where(F.size("sorted") == F.col("part_count"))
        .select(F.col("sorted.raw").alias("parts"), "observed_at", "source", "license")
    )
    return (
        single.unionByName(multi)
        .withColumn("m", decode_udf("parts", "observed_at"))
        .where(F.col("m").isNotNull())
        .select("m.*", F.col("observed_at").alias("ts"), F.col("source").alias("feed"), "license")
        .withColumn("source", F.lit("live"))
    )


# ---------------------------------------------------------------- history: bronze.hais


def snake_case(columns: list[str]) -> list[str]:
    """Delta rejects spaces and some symbols in column names; also make names unique."""
    result: list[str] = []
    for i, name in enumerate(columns):
        clean = re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower() or f"col_{i}"
        while clean in result:
            clean = f"{clean}_{i}"
        result.append(clean)
    return result


def header_names(line: str, delimiter: str) -> list[str]:
    return snake_case([c.strip().strip('"') for c in line.lstrip("\ufeff").split(delimiter)])


def split_hais_csv(spark: SparkSession, settings: Settings, batch: DataFrame) -> DataFrame:
    """Bronze HAIS lines -> one string column per CSV field, named after the file's header line.

    A file's header is its lowest line number in bronze.hais; it may have landed in an earlier
    batch than the rows, so it is looked up in the whole table.
    """
    sep = settings.hais_delimiter
    keep = ["_source_file", "_ingested_at"]
    if not settings.hais_header:
        width = max(len(r[0].split(sep)) for r in batch.select("raw").limit(100).collect())
        schema = ", ".join(f"c{i} STRING" for i in range(width))
        return batch.select(F.from_csv("raw", schema, {"sep": sep}).alias("r"), *keep).select("r.*", *keep)

    files = batch.select("_source_file").distinct()
    headers = (
        read_delta(spark, settings.bronze("hais"))
        .where(F.col("_line").isNotNull())
        .join(files, "_source_file")
        .groupBy("_source_file")
        .agg(F.min_by("raw", "_line").alias("_header"), F.min("_line").alias("_header_line"))
    )
    rows = batch.join(F.broadcast(headers), "_source_file").where(F.col("_line") != F.col("_header_line"))
    parts = []
    for (line,) in headers.select("_header").distinct().collect():
        schema = ", ".join(f"`{n}` STRING" for n in header_names(line, sep))
        parts.append(
            rows.where(F.col("_header") == line)
            .select(F.from_csv("raw", schema, {"sep": sep}).alias("r"), *keep)
            .select("r.*", *keep)
        )
    if not parts:
        return spark.createDataFrame([], "_source_file string, _ingested_at timestamp")
    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), parts)


def hais_mapping(columns: list[str]) -> tuple[dict[str, str], str]:
    config = yaml.safe_load(HAIS_CONFIG.read_text(encoding="utf-8"))
    present = set(columns)
    mapping = {}
    for field, candidates in config["columns"].items():
        found = next((c for c in candidates if c in present), None)
        if found:
            mapping[field] = found
    missing = {"mmsi", "ts", "lat", "lon"} - set(mapping)
    if missing:
        raise ValueError(f"bronze.hais has no column for {sorted(missing)}; columns: {columns}. Edit {HAIS_CONFIG}")
    return mapping, config.get("ts_format") or ""


def _num(column: str | None, kind: str = "double") -> Column:
    if column is None:
        return F.lit(None).cast(kind)
    return F.regexp_replace(F.trim(F.col(column)), ",", ".").cast(kind)  # decimal comma in some exports


def _hais_time(column: str, ts_format: str) -> Column:
    value = F.trim(F.col(column))
    if ts_format:
        return F.to_timestamp(value, ts_format)
    return F.when(value.rlike(r"^\d{9,10}$"), F.to_timestamp(value.cast("long"))).otherwise(F.to_timestamp(value))


def map_hais_csv(batch: DataFrame, mapping: dict[str, str], ts_format: str) -> DataFrame:
    """Typed rows in the same shape as ``decode_raw``: positions, plus static fields when present."""
    m = mapping.get
    sog, cog, heading = _num(m("sog")), _num(m("cog")), _num(m("heading"), "int")
    lat, lon = _num(m("lat")), _num(m("lon"))
    msg_type = _num(m("msg_type"), "int") if m("msg_type") else F.lit(1)
    text = lambda f: F.trim(F.col(m(f))) if m(f) else F.lit(None).cast("string")  # noqa: E731
    return batch.select(
        msg_type.alias("msg_type"),
        _num(m("mmsi"), "long").alias("mmsi"),
        F.when(F.abs(lat) <= 90, lat).alias("lat"),
        F.when(F.abs(lon) <= 180, lon).alias("lon"),
        F.when(sog < 102.3, sog).alias("sog"),
        F.when(cog < 360, cog).alias("cog"),
        F.when(heading < 360, heading).alias("heading"),
        _num(m("nav_status"), "int").alias("nav_status"),
        _num(m("imo"), "long").alias("imo"),
        text("call_sign").alias("call_sign"),
        text("name").alias("name"),
        _num(m("ship_type"), "int").alias("ship_type"),
        _num(m("length")).alias("length"),
        F.lit(None).cast("double").alias("beam"),
        _num(m("draught")).alias("draught"),
        text("destination").alias("destination"),
        F.lit(None).cast("timestamp").alias("ais_eta"),
        _hais_time(m("ts"), ts_format).alias("ts"),
        F.lit(HAIS_FEED).alias("feed"),
        F.lit(HAIS_LICENSE).alias("license"),
        F.lit("hais").alias("source"),
    )


def decode_hais_nmea(batch: DataFrame) -> DataFrame:
    """NMEA HAIS lines carry their time in the tag block (c:). Bronze does not keep line order,
    so only single-part messages (all position reports) are decoded."""
    time_s = F.regexp_extract("raw", r"^\\[^\\]*c:(\d{9,13})", 1)
    ts = F.when(F.length(time_s) > 11, F.to_timestamp(time_s.cast("double") / 1000)).otherwise(
        F.to_timestamp(time_s.cast("long"))
    )
    lines = batch.select("raw", F.when(time_s != "", ts).alias("observed_at"))
    return (
        lines.where(F.split(F.regexp_replace("raw", r"^\\[^\\]*\\", ""), ",")[1] == "1")
        .withColumn("m", decode_udf(F.array("raw"), "observed_at"))
        .where(F.col("m").isNotNull())
        .select(
            "m.*",
            F.col("observed_at").alias("ts"),
            F.lit(HAIS_FEED).alias("feed"),
            F.lit(HAIS_LICENSE).alias("license"),
            F.lit("hais").alias("source"),
        )
    )


# ---------------------------------------------------------------- cleaning


def reject_reason(now: datetime) -> Column:
    latest = F.lit(now.replace(tzinfo=None)) + F.expr(f"INTERVAL {rules.MAX_CLOCK_SKEW_MIN} MINUTES")
    return (
        F.when(F.col("mmsi").isNull() | ~F.col("mmsi").between(rules.MMSI_MIN, rules.MMSI_MAX), "invalid_mmsi")
        .when(
            F.col("ts").isNull() | (F.col("ts") < F.lit(rules.EARLIEST_TS).cast("timestamp")) | (F.col("ts") > latest),
            "invalid_timestamp",
        )
        .when(
            F.col("lat").isNull() | F.col("lon").isNull() | ((F.col("lat") == 0) & (F.col("lon") == 0)),
            "invalid_position",
        )
        .when(F.col("sog").isNotNull() & ~F.col("sog").between(0, rules.MAX_SOG_KN), "invalid_speed")
    )


def clean_positions(messages: DataFrame, now: datetime) -> tuple[DataFrame, DataFrame]:
    """(valid deduplicated positions, rejected rows with reject_reason)."""
    positions = messages.where(F.col("msg_type").isin(*ais_decode.POSITION_TYPES)).select(*POSITION_COLUMNS)
    checked = positions.withColumn("reject_reason", reject_reason(now))
    rejected = checked.where(F.col("reject_reason").isNotNull())
    slot = F.floor(F.col("ts").cast("double") / rules.POSITION_SLOT_S).cast("long")
    first_in_slot = F.row_number().over(Window.partitionBy("mmsi", "slot").orderBy("ts", "feed"))
    valid = (
        checked.where(F.col("reject_reason").isNull())
        .drop("reject_reason")
        .withColumn("slot", slot)
        .withColumn("_rn", first_in_slot)
        .where(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("ts_date", F.date_format("ts", "yyyy-MM-dd"))
        .withColumn("_loaded_at", F.lit(now.replace(tzinfo=None)))
    )
    return valid, rejected


def latest_static(messages: DataFrame, aliases: dict[str, str]) -> DataFrame:
    """Newest static record per MMSI in the batch, with vessel_type and destination_port_id."""

    @F.udf(T.StringType())
    def port_udf(destination: str | None) -> str | None:
        return rules.match_destination(destination, aliases)

    static = (
        messages.where((F.col("msg_type") == 5) | ((F.col("source") == "hais") & F.col("ship_type").isNotNull()))
        .where(F.col("mmsi").between(rules.MMSI_MIN, rules.MMSI_MAX) & F.col("ts").isNotNull())
        .withColumnRenamed("ts", "updated_at")
        .select(*STATIC_COLUMNS)
    )
    newest = F.row_number().over(Window.partitionBy("mmsi").orderBy(F.col("updated_at").desc()))
    return (
        static.withColumn("_rn", newest)
        .where(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("vessel_type", vessel_type_udf("ship_type"))
        .withColumn("destination_port_id", port_udf("destination"))
    )


def eta_reports(messages: DataFrame) -> DataFrame:
    """When each vessel first reported each (destination, AIS ETA): the history the ETA model's
    crew-ETA baseline needs (silver.vessel_static keeps only the latest report)."""
    return (
        messages.where((F.col("msg_type") == 5) & F.col("ais_eta").isNotNull() & F.col("ts").isNotNull())
        .where(F.col("mmsi").between(rules.MMSI_MIN, rules.MMSI_MAX))
        .groupBy("mmsi", "destination", "ais_eta")
        .agg(F.min("ts").alias("reported_at"))
        .select("mmsi", "reported_at", "destination", "ais_eta")
        .dropDuplicates(["mmsi", "reported_at"])
    )


def port_aliases(spark: SparkSession, settings: Settings) -> dict[str, str]:
    ports = read_delta(spark, settings.bronze("kystinfo_ports"))
    if ports is None:
        log.warning(
            "bronze.kystinfo_ports missing: run the marley_pipeline DAG (reference group); destinations stay unmatched"
        )
        return {}
    return {alias: row["port_id"] for row in ports.select("port_id", "aliases").collect() for alias in row["aliases"]}


# ---------------------------------------------------------------- job


def round_cutoff(batches: list[tuple[datetime, int]], max_rows: int = MAX_ROWS_PER_ROUND) -> datetime | None:
    """Last ingest time of this round: whole batches (one ``_ingested_at`` each, oldest first) up
    to ``max_rows`` rows; at least one batch, even a bigger one, so the job always moves on."""
    cutoff, total = None, 0
    for ingested_at, rows in batches:
        if cutoff is not None and total + rows > max_rows:
            break
        cutoff, total = ingested_at, total + rows
    return cutoff


def new_rows(spark: SparkSession, settings: Settings, table: str) -> tuple[DataFrame | None, datetime | None]:
    """The next round of Bronze rows ingested since the last run, and its watermark."""
    bronze = read_delta(spark, settings.bronze(table))
    if bronze is None:
        return None, None
    watermark = get_watermark(spark, settings, table)
    if watermark is not None:
        bronze = bronze.where(F.col("_ingested_at") > F.lit(watermark))
    batches = [(r[0], r[1]) for r in bronze.groupBy("_ingested_at").count().orderBy("_ingested_at").collect()]
    cutoff = round_cutoff(batches)
    return (bronze.where(F.col("_ingested_at") <= F.lit(cutoff)), cutoff) if cutoff is not None else (None, None)


def load_batches(spark: SparkSession, settings: Settings) -> tuple[list[DataFrame], dict[str, datetime]]:
    messages, marks = [], {}

    raw, mark = new_rows(spark, settings, "ais_raw")
    if raw is not None:
        try:
            enforce(spark, settings, raw, "bronze.ais_raw", suites.bronze_ais_raw())
        except GateFailed:
            set_watermark(spark, settings, "ais_raw", mark)  # quarantined: do not read this batch again
            raise
        messages.append(decode_raw(raw))
        marks["ais_raw"] = mark

    hais, mark = new_rows(spark, settings, "hais")
    if hais is not None:
        if settings.hais_format == "nmea":
            checks, decoded = suites.bronze_hais(["raw"]), decode_hais_nmea(hais)
        else:
            hais = split_hais_csv(spark, settings, hais)
            mapping, ts_format = hais_mapping(hais.columns)
            checks, decoded = suites.bronze_hais(list(mapping.values())), map_hais_csv(hais, mapping, ts_format)
        try:
            enforce(spark, settings, hais, "bronze.hais", checks)
        except GateFailed:
            set_watermark(spark, settings, "hais", mark)
            raise
        messages.append(decoded)
        marks["hais"] = mark
    return messages, marks


def set_marks(spark: SparkSession, settings: Settings, marks: dict[str, datetime]) -> None:
    for source, mark in marks.items():
        set_watermark(spark, settings, source, mark)


def run(spark: SparkSession, settings: Settings) -> None:
    """Rounds until Bronze is caught up."""
    rounds = 0
    while run_round(spark, settings):
        rounds += 1
    log.info("No new Bronze AIS rows" if rounds == 0 else f"Silver AIS caught up in {rounds} round(s)")


def run_round(spark: SparkSession, settings: Settings) -> bool:
    """One round (at most MAX_ROWS_PER_ROUND new rows per source); False when nothing was new."""
    now = datetime.now(UTC)
    batches, marks = load_batches(spark, settings)
    if not batches:
        return False

    messages = batches[0] if len(batches) == 1 else batches[0].unionByName(batches[1])
    messages = messages.persist()  # decoded once, used for positions, rejects and static data

    positions, rejected = clean_positions(messages, now)
    positions = positions.persist()
    try:
        append(
            rejected.withColumn("_rejected_at", F.lit(now.replace(tzinfo=None))),
            settings.quarantine("silver_ais_positions_rejected"),
        )
        try:
            enforce(spark, settings, positions, "silver.ais_positions", suites.silver_positions())
            merge_new(spark, positions, settings.silver("ais_positions"), ["mmsi", "slot"], partition_by="ts_date")

            static = latest_static(messages, port_aliases(spark, settings))
            enforce(spark, settings, static, "silver.vessel_static", suites.silver_static())
            merge_new(
                spark, static, settings.silver("vessel_static"), ["mmsi"], update_if="s.updated_at > t.updated_at"
            )
            merge_new(spark, eta_reports(messages), settings.silver("ais_eta_reports"), ["mmsi", "reported_at"])
        except GateFailed:
            # The batch is quarantined: move on so it is not read again. Any other error leaves the
            # watermarks where they were, so a retry reprocesses the same rows (merges are idempotent).
            set_marks(spark, settings, marks)
            raise
        set_marks(spark, settings, marks)
        log.info("Silver AIS updated from %s up to %s", ", ".join(marks), max(marks.values()))
    finally:
        positions.unpersist()
        messages.unpersist()
    return True


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = Settings.from_env()
    spark = get_spark("silver_ais", settings)
    try:
        with exit_on_gate_failure():
            run(spark, settings)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
