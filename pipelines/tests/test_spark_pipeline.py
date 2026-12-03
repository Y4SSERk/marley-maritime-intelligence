"""End-to-end Bronze -> Silver -> Gold on synthetic data, with Spark and Delta on local disk.

Needs pyspark, delta-spark, pyais and great_expectations (the Airflow image has them):
  docker compose run --rm --no-deps --entrypoint bash airflow -c \\
    "pip install -q pytest && cd /opt/marley/pipelines && python -m pytest tests"
A vessel leaves Stavanger, sails to Bergen and moors; a pleasure craft does the same; one
message is heard twice; one has an invalid MMSI. No MinIO or PostgreSQL is used.
"""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime, timedelta

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")
pytest.importorskip("great_expectations")
from pyais.encode import encode_dict  # noqa: E402

CARGO, LEISURE, JITTER, UNSEEN, BAD = 257111000, 257222000, 257333000, 257444000, 123
STAVANGER = (58.9700, 5.7300)
BERGEN = (60.3950, 5.3200)
START = (datetime.now(UTC) - timedelta(days=2)).replace(minute=0, second=0, microsecond=0)


def _sentences(msg: dict) -> list[str]:
    return encode_dict(msg, radio_channel="A", talker_id="AI")


def _position(mmsi: int, lat: float, lon: float, sog: float, status: int) -> list[str]:
    return _sentences({"type": 1, "mmsi": mmsi, "lat": lat, "lon": lon, "speed": sog, "course": 0,
                       "heading": 0, "status": status})  # fmt: skip


def _static(mmsi: int, ship_type: int, name: str) -> list[str]:
    return _sentences({"type": 5, "mmsi": mmsi, "shipname": name, "ship_type": ship_type, "to_bow": 80,
                       "to_stern": 20, "to_port": 8, "to_starboard": 8, "draught": 6.5, "destination": "BERGEN",
                       "month": START.month, "day": START.day, "hour": 12, "minute": 0, "callsign": "LA1234"})  # fmt: skip


def voyage(mmsi: int) -> list[tuple[datetime, list[str]]]:
    """1 h moored in Stavanger, ~6.5 h at 15 kn to Bergen, 1 h moored in Bergen; one fix a minute."""
    events = []
    t = START
    for _ in range(60):
        events.append((t, _position(mmsi, *STAVANGER, 0.0, 5)))
        t += timedelta(minutes=1)
    distance = 85.5  # nm, great circle
    steps = int(distance / 15 * 60)
    for i in range(1, steps):
        f = i / steps
        lat = STAVANGER[0] + f * (BERGEN[0] - STAVANGER[0])
        lon = STAVANGER[1] + f * (BERGEN[1] - STAVANGER[1])
        events.append((t, _position(mmsi, lat, lon, 15.0, 0)))
        t += timedelta(minutes=1)
    for _ in range(60):
        events.append((t, _position(mmsi, *BERGEN, 0.2, 5)))
        t += timedelta(minutes=1)
    return events


def jitter(mmsi: int) -> list[tuple[datetime, list[str]]]:
    """A moored vessel whose GPS wanders across the edge of Bergen's circle, then stays inside:
    it never sails, so it never arrives."""
    edge = BERGEN[0] + 1.5 / 60  # radius 1.5 nm north of the centre
    events = []
    for i in range(10):
        lat = edge + (0.001 if i % 2 == 0 else -0.001)
        events.append((START + timedelta(minutes=i), _position(mmsi, lat, BERGEN[1], 0.1, 5)))
    for i in range(10, 30):
        events.append((START + timedelta(minutes=i), _position(mmsi, edge - 0.001, BERGEN[1], 0.0, 5)))
    return events


def unseen_arrival(mmsi: int) -> list[tuple[datetime, list[str]]]:
    """Seen sailing 40 nm south of Bergen, then (after a 2 h coverage gap) already moored in port:
    the arrival time is unknown, so no arrival is recorded."""
    events = [(START + timedelta(minutes=i), _position(mmsi, BERGEN[0] - 0.7, BERGEN[1], 15.0, 0)) for i in range(10)]
    events += [(START + timedelta(hours=2, minutes=i), _position(mmsi, *BERGEN, 0.0, 5)) for i in range(30)]
    return events


def bronze_ais_raw(spark, events, ingested_at: datetime, offset0: int = 0):
    rows = []
    offset = offset0
    for observed, sentences in events:
        for line in sentences:
            rows.append((line, "barentswatch", "s1", "NLOD-2.0", observed.replace(tzinfo=None),
                         observed.replace(tzinfo=None), 0, offset, observed.replace(tzinfo=None),
                         ingested_at.replace(tzinfo=None), observed.strftime("%Y-%m-%d")))  # fmt: skip
            offset += 1
    return spark.createDataFrame(
        rows,
        "raw string, source string, station string, license string, observed_at timestamp, received_at timestamp, "
        "kafka_partition int, kafka_offset long, kafka_timestamp timestamp, _ingested_at timestamp, "
        "ingest_date string",
    )


@pytest.fixture(scope="module")
def env(tmp_path_factory):
    import os

    lake = tmp_path_factory.mktemp("lake")
    os.environ.update(
        LAKEHOUSE_URI=f"file://{lake}", S3_ACCESS_KEY="x", S3_SECRET_KEY="x", POSTGRES_USER="x",
        POSTGRES_PASSWORD="x", DQ_RECORD_TO_POSTGRES="false", SPARK_DRIVER_MEMORY="1g",
    )  # fmt: skip
    from ingestion.common.settings import Settings
    from ingestion.common.spark import get_spark

    settings = Settings.from_env()
    spark = get_spark("tests", settings)
    yield spark, settings
    spark.stop()


@pytest.fixture(scope="module")
def pipeline(env):
    from ingestion.common.spark import append
    from transform import gold, silver_ais, silver_voyages, silver_weather

    spark, settings = env
    ports = spark.createDataFrame(
        [("NOBGO", "Bergen", *BERGEN, 1.5, ["BERGEN", "NOBGO", "NO BGO"]),
         ("NOSVG", "Stavanger", *STAVANGER, 1.5, ["STAVANGER", "NOSVG"])],
        "port_id string, name string, lat double, lon double, radius_nm double, aliases array<string>",
    )  # fmt: skip
    ports.write.format("delta").save(settings.bronze("kystinfo_ports"))

    events = voyage(CARGO) + voyage(LEISURE) + jitter(JITTER) + unseen_arrival(UNSEEN)
    events.append((START, _static(CARGO, 70, "MARLEY CARGO")))
    events.append((START, _static(LEISURE, 37, "PRIVATE BOAT")))
    events.append((START + timedelta(minutes=5), _position(BAD, *STAVANGER, 0.0, 5)))
    events.append(events[100])  # the same message heard by a second base station
    append(bronze_ais_raw(spark, events, datetime.now(UTC)), settings.bronze("ais_raw"), partition_by="ingest_date")

    # Frost: hourly wind in Bergen (12 m/s: "strong") and the station metadata.
    hours = [START + timedelta(hours=h) for h in range(12)]
    observations = {"data": [{"sourceId": "SN50540:0", "referenceTime": h.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                              "observations": [{"elementId": "wind_speed", "value": 12.0, "unit": "m/s",
                                                "timeOffset": "PT0H", "timeResolution": "PT1H"}]} for h in hours]}  # fmt: skip
    sources = {"data": [{"id": "SN50540", "name": "BERGEN - FLORIDA", "masl": 12,
                         "geometry": {"coordinates": [5.3327, 60.383]}}]}  # fmt: skip
    schema = "request_id string, endpoint string, params string, http_status int, response_json string, " \
             "fetched_at timestamp, window_date string"  # fmt: skip
    now = datetime.now(UTC).replace(tzinfo=None)
    day = START.strftime("%Y-%m-%d")
    for table, body in (("frost_observations", observations), ("frost_sources", sources)):
        spark.createDataFrame([("r1", table, "{}", 200, json.dumps(body), now, day)], schema).write.format(
            "delta"
        ).partitionBy("window_date").save(settings.bronze(table))

    silver_ais.run(spark, settings)
    silver_weather.run(spark, settings)
    silver_voyages.run(spark, settings, full=False)
    gold.run(spark, settings, publish=False)
    return spark, settings


def _delta(spark, path):
    return spark.read.format("delta").load(path)


def test_silver_positions_are_clean_and_deduplicated(pipeline) -> None:
    spark, settings = pipeline
    positions = _delta(spark, settings.silver("ais_positions"))
    assert positions.where(f"mmsi = {BAD}").count() == 0
    assert positions.groupBy("mmsi", "slot").count().where("count > 1").count() == 0
    per_vessel = {r["mmsi"]: r["count"] for r in positions.groupBy("mmsi").count().collect()}
    assert set(per_vessel) == {CARGO, LEISURE, JITTER, UNSEEN}
    # One fix a minute, 30 s slots: every fix is kept once, the duplicate is dropped.
    assert per_vessel[CARGO] == len(voyage(CARGO))

    rejected = _delta(spark, settings.quarantine("silver_ais_positions_rejected"))
    assert [r["reject_reason"] for r in rejected.collect()] == ["invalid_mmsi"]


def test_silver_static_matches_destination(pipeline) -> None:
    spark, settings = pipeline
    static = {r["mmsi"]: r for r in _delta(spark, settings.silver("vessel_static")).collect()}
    assert static[CARGO]["destination_port_id"] == "NOBGO"
    assert static[CARGO]["vessel_type"] == "cargo"
    assert static[CARGO]["name"] == "MARLEY CARGO"
    assert static[CARGO]["length"] == 100.0
    assert static[LEISURE]["vessel_type"] == "leisure"


def test_voyage_and_arrival_detected(pipeline) -> None:
    spark, settings = pipeline
    voyages = {r["mmsi"]: r for r in _delta(spark, settings.silver("voyages")).collect()}
    # Departures from Stavanger start the track (no arrival there); the jittering vessel never sailed;
    # the unseen one was last seen 2 h before it was found moored.
    assert set(voyages) == {CARGO, LEISURE}
    v = voyages[CARGO]
    assert (v["port_id"], v["origin_port_id"]) == ("NOBGO", "NOSVG")
    assert v["departed_at"].replace(tzinfo=UTC) == START + timedelta(minutes=59)
    assert 330 < v["duration_min"] < 360  # ~85.5 nm at 15 kn
    assert 80 < v["distance_nm"] < 90
    assert v["dwell_min"] == pytest.approx(59, abs=1)


def test_silver_weather_flattened(pipeline) -> None:
    spark, settings = pipeline
    weather = _delta(spark, settings.silver("weather_observations"))
    assert weather.count() == 12
    row = weather.first()
    assert (row["station_id"], row["element"], row["value"]) == ("SN50540", "wind_speed", 12.0)
    assert row["lat"] == pytest.approx(60.383)


def test_gold_arrivals_cube_and_gdpr(pipeline) -> None:
    spark, settings = pipeline
    arrivals = _delta(spark, settings.gold("port_arrivals")).collect()
    assert len(arrivals) == 1  # the leisure craft is excluded from Gold
    a = arrivals[0]
    assert (a["mmsi"], a["port_name"], a["vessel_type"]) == (CARGO, "Bergen", "cargo")
    assert (a["station_id"], a["wind_speed"], a["weather_condition"]) == ("SN50540", 12.0, "strong")

    cube = _delta(spark, settings.gold("arrival_cube"))
    assert cube.count() == 16  # 2^4 groupings of one fact
    total = cube.where("grouping_level = 15").first()
    assert (total["port_id"], total["vessel_type"], total["arrivals"]) == ("ALL", "ALL", 1)
    daily = _delta(spark, settings.gold("port_arrivals_daily")).first()
    assert (daily["port_id"], daily["arrivals"]) == ("NOBGO", 1)


def test_rerun_is_idempotent(pipeline) -> None:
    from transform import silver_ais, silver_voyages

    spark, settings = pipeline
    before = _delta(spark, settings.silver("ais_positions")).count()
    silver_ais.run(spark, settings)  # nothing new in Bronze
    silver_voyages.run(spark, settings, full=True)
    assert _delta(spark, settings.silver("ais_positions")).count() == before
    assert _delta(spark, settings.silver("voyages")).count() == 2


def test_bronze_gate_quarantines_a_bad_batch(pipeline) -> None:
    from ingestion.common.spark import append
    from quality.gates import GateFailed
    from transform import silver_ais

    spark, settings = pipeline
    garbage = [(START, ["not an AIS sentence"]) for _ in range(20)]
    append(bronze_ais_raw(spark, garbage, datetime.now(UTC) + timedelta(seconds=5), offset0=10_000),
           settings.bronze("ais_raw"), partition_by="ingest_date")  # fmt: skip
    with pytest.raises(GateFailed):
        silver_ais.run(spark, settings)
    assert _delta(spark, settings.quarantine("bronze_ais_raw")).count() == 20
    silver_ais.run(spark, settings)  # watermark moved past the quarantined batch: nothing to do


def test_distance_helper_matches_python(pipeline) -> None:
    from pyspark.sql import functions as F

    from ingestion.kystinfo import haversine_nm
    from transform.silver_voyages import haversine_nm as spark_haversine

    spark, _ = pipeline
    value = spark.range(1).select(spark_haversine(F.lit(STAVANGER[0]), F.lit(STAVANGER[1]), F.lit(BERGEN[0]),
                                                  F.lit(BERGEN[1]))).first()[0]  # fmt: skip
    assert value == pytest.approx(haversine_nm(*STAVANGER, *BERGEN))
    assert not math.isnan(value)
