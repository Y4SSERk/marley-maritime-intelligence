"""End-to-end Bronze -> Silver -> Gold on synthetic data, with Spark and Delta on local disk.

Needs pyspark, delta-spark, pyais and great_expectations (pipelines/uv.lock): `make test-spark` runs it in
the Airflow image, CI on Linux with `uv sync` in pipelines/.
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
from pyais.encode import encode_dict

CARGO, LEISURE, JITTER, UNSEEN, BAD = 257111000, 257222000, 257333000, 257444000, 123
STAVANGER = (58.9700, 5.7300)
BERGEN = (60.3950, 5.3200)
START = (datetime.now(UTC) - timedelta(days=2)).replace(minute=0, second=0, microsecond=0)


def _sentences(msg: dict) -> list[str]:
    return encode_dict(msg, radio_channel="A", talker_id="AI")


def _position(mmsi: int, lat: float, lon: float, sog: float, status: int) -> list[str]:
    return _sentences(
        {"type": 1, "mmsi": mmsi, "lat": lat, "lon": lon, "speed": sog, "course": 0, "heading": 0, "status": status}
    )


def _static(mmsi: int, ship_type: int, name: str) -> list[str]:
    return _sentences(
        {
            "type": 5,
            "mmsi": mmsi,
            "shipname": name,
            "ship_type": ship_type,
            "to_bow": 80,
            "to_stern": 20,
            "to_port": 8,
            "to_starboard": 8,
            "draught": 6.5,
            "destination": "BERGEN",
            "month": START.month,
            "day": START.day,
            "hour": 12,
            "minute": 0,
            "callsign": "LA1234",
        }
    )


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
            rows.append(
                (
                    line,
                    "barentswatch",
                    "s1",
                    "NLOD-2.0",
                    observed.replace(tzinfo=None),
                    observed.replace(tzinfo=None),
                    0,
                    offset,
                    observed.replace(tzinfo=None),
                    ingested_at.replace(tzinfo=None),
                    observed.strftime("%Y-%m-%d"),
                )
            )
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
        LAKEHOUSE_URI=f"file://{lake}",
        S3_ACCESS_KEY="x",
        S3_SECRET_KEY="x",
        POSTGRES_USER="x",
        POSTGRES_PASSWORD="x",
        DQ_RECORD_TO_POSTGRES="false",
        SPARK_DRIVER_MEMORY="1g",
    )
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
        [
            ("NOBGO", "Bergen", *BERGEN, 1.5, ["BERGEN", "NOBGO", "NO BGO"]),
            ("NOSVG", "Stavanger", *STAVANGER, 1.5, ["STAVANGER", "NOSVG"]),
        ],
        "port_id string, name string, lat double, lon double, radius_nm double, aliases array<string>",
    )
    ports.write.format("delta").save(settings.bronze("kystinfo_ports"))

    events = voyage(CARGO) + voyage(LEISURE) + jitter(JITTER) + unseen_arrival(UNSEEN)
    events.append((START, _static(CARGO, 70, "MARLEY CARGO")))
    events.append((START, _static(LEISURE, 37, "PRIVATE BOAT")))
    events.append((START + timedelta(minutes=5), _position(BAD, *STAVANGER, 0.0, 5)))
    events.append(events[100])  # the same message heard by a second base station
    append(bronze_ais_raw(spark, events, datetime.now(UTC)), settings.bronze("ais_raw"), partition_by="ingest_date")

    # Frost: hourly wind in Bergen (12 m/s: "strong") and the station metadata.
    hours = [START + timedelta(hours=h) for h in range(12)]
    observations = {
        "data": [
            {
                "sourceId": "SN50540:0",
                "referenceTime": h.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                "observations": [
                    {
                        "elementId": "wind_speed",
                        "value": 12.0,
                        "unit": "m/s",
                        "timeOffset": "PT0H",
                        "timeResolution": "PT1H",
                    }
                ],
            }
            for h in hours
        ]
    }
    sources = {
        "data": [
            {"id": "SN50540", "name": "BERGEN - FLORIDA", "masl": 12, "geometry": {"coordinates": [5.3327, 60.383]}}
        ]
    }
    schema = (
        "request_id string, endpoint string, params string, http_status int, response_json string, "
        "fetched_at timestamp, window_date string"
    )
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


def test_lambda_reconciliation_in_gold(pipeline) -> None:
    """Live predictions (speed layer) meet the arrival the batch layer detected."""
    from transform import gold

    spark, settings = pipeline
    arrivals = _delta(spark, settings.gold("port_arrivals"))
    arrived = arrivals.first()["arrived_at"]
    predictions = spark.createDataFrame(
        [
            (CARGO, arrived - timedelta(hours=2), "NOBGO", 110.0, "4"),  # arrives 120 min later
            (LEISURE, arrived - timedelta(hours=2), "NOBGO", 100.0, "4"),  # leisure: not in Gold (GDPR)
            (CARGO, arrived - timedelta(days=5), "NOOSL", 300.0, "4"),  # never reached Oslo
            (CARGO, datetime.now(UTC).replace(tzinfo=None), "NOOSL", 60.0, "4"),  # still sailing
        ],
        "mmsi long, predicted_at timestamp, port_id string, predicted_min double, model_version string",
    )
    vessels = _delta(spark, settings.silver("vessel_static"))
    rows = gold.reconcile(predictions, arrivals, vessels, exclude_leisure=True).orderBy("predicted_at").collect()
    assert [(r["mmsi"], r["status"]) for r in rows] == [(CARGO, "no_arrival"), (CARGO, "arrived"), (CARGO, "pending")]
    hit = rows[1]
    assert (hit["actual_min"], hit["error_min"], hit["vessel_type"]) == (120.0, -10.0, "cargo")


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
    append(
        bronze_ais_raw(spark, garbage, datetime.now(UTC) + timedelta(seconds=5), offset0=10_000),
        settings.bronze("ais_raw"),
        partition_by="ingest_date",
    )
    with pytest.raises(GateFailed):
        silver_ais.run(spark, settings)
    assert _delta(spark, settings.quarantine("bronze_ais_raw")).count() == 20
    silver_ais.run(spark, settings)  # watermark moved past the quarantined batch: nothing to do


def test_distance_helper_matches_python(pipeline) -> None:
    from pyspark.sql import functions as F

    from ingestion.kystinfo import haversine_nm
    from transform.silver_voyages import haversine_nm as spark_haversine

    spark, _ = pipeline
    value = (
        spark.range(1)
        .select(spark_haversine(F.lit(STAVANGER[0]), F.lit(STAVANGER[1]), F.lit(BERGEN[0]), F.lit(BERGEN[1])))
        .first()[0]
    )
    assert value == pytest.approx(haversine_nm(*STAVANGER, *BERGEN))
    assert not math.isnan(value)


def test_eta_features_and_exported_model(pipeline) -> None:
    """gold.eta_features from the synthetic voyage, and a tiny GBT whose JSON export predicts like Spark
    (a check of ml/train.py's export on toy data, not a training run)."""
    from pyspark.ml.regression import GBTRegressor

    from ml import dataset
    from ml import features as fx
    from ml.model import GbtModel
    from ml.train import check_export, export_trees, prepare

    spark, settings = pipeline
    assert dataset.run(spark, settings)
    table = _delta(spark, settings.gold("eta_features"))
    rows = table.orderBy("ts").collect()
    assert {r["mmsi"] for r in rows} == {CARGO}  # the leisure craft is excluded (GDPR)
    assert 60 <= len(rows) <= 75  # ~340 min under way, one row per 5 minutes
    labels = [r["minutes_remaining"] for r in rows]
    assert labels == sorted(labels, reverse=True) and 0 < labels[-1] < labels[0] < 360
    first = rows[0]
    assert first["port_id"] == "NOBGO" and first["vessel_type"] == fx.vessel_type_code(70)
    assert first["dist_speed_min"] == pytest.approx(first["remaining_nm"] / first["sog"] * 60)
    assert first["ais_eta_min"] is not None  # type 5 report sent in port before departure
    assert rows[-1]["closing_speed_1h"] == pytest.approx(15.0, rel=0.05)
    assert any(r["wind_speed"] == 12.0 for r in rows[-10:])  # near Bergen: SN50540 within 30 nm

    data = prepare(table)
    model = GBTRegressor(featuresCol="features", labelCol="minutes_remaining", maxIter=5, maxDepth=3).fit(data)
    exported = GbtModel({"features": list(fx.FEATURES), "trees": export_trees(model)})
    assert check_export(exported, model.transform(data)) < 1e-6


def test_training_rows_start_after_the_last_stop_outside_the_port(env) -> None:
    """A round trip with a call at an unlisted terminal: rows start when the vessel leaves it.
    A short stop, and waiting inside the destination area, do not cut the voyage."""
    from ml import dataset

    spark, _ = env
    t0 = datetime(2026, 12, 1, 8, tzinfo=UTC)
    radius = 1.5
    # (minute, sog, nav_status, remaining_nm)
    track = {
        "terminal": [(0, 12, 0, 8.0), (20, 0.1, 5, 6.0), (30, 0.1, 5, 6.0), (40, 0.2, 5, 6.0),  # 20 min moored
                     (50, 11, 0, 4.0), (60, 11, 0, 2.0)],
        "short": [(0, 12, 0, 8.0), (10, 0.3, 0, 6.0), (15, 0.3, 0, 6.0), (20, 12, 0, 4.0)],  # 5 min: kept
        "inside": [(0, 12, 0, 4.0), (10, 0.0, 1, 1.0), (40, 0.0, 1, 1.0), (50, 3, 0, 1.2)],  # waiting in port
        "two": [(0, 0.0, 5, 9.0), (15, 0.0, 5, 9.0), (25, 12, 0, 7.0), (30, 0.1, 5, 5.0), (45, 0.1, 5, 5.0),
                (50, 10, 0, 3.0)],
    }  # fmt: skip
    rows = [
        (voyage, t0 + timedelta(minutes=m), float(sog), status, nm, radius)
        for voyage, points in track.items()
        for m, sog, status, nm in points
    ]
    df = spark.createDataFrame(rows, "voyage_id string, ts timestamp, sog double, nav_status int, "
                                     "remaining_nm double, radius_nm double")  # fmt: skip
    starts = {r["voyage_id"]: r["leg_start"] for r in dataset.leg_starts(df).collect()}
    assert starts == {
        "terminal": t0.replace(tzinfo=None) + timedelta(minutes=40),
        "two": t0.replace(tzinfo=None) + timedelta(minutes=45),  # the last of two stops
    }


def test_gdpr_retention_purge(env) -> None:
    from transform import maintenance

    spark, settings = env
    path = settings.bronze("retention_probe")
    old = (datetime.now(UTC) - timedelta(days=maintenance.RETENTION_DAYS + 3)).strftime("%Y-%m-%d")
    new = datetime.now(UTC).strftime("%Y-%m-%d")
    spark.createDataFrame([(1, old), (2, new)], "mmsi long, ingest_date string").write.format("delta").save(path)
    maintenance.purge(spark, path, "ingest_date")
    assert [r["mmsi"] for r in _delta(spark, path).collect()] == [2]


def test_hais_csv_split_uses_each_files_header(env, tmp_path) -> None:
    """Kafka Connect lines -> columns named by each file's own header, even one read in an earlier batch."""
    from dataclasses import replace

    from transform.silver_ais import hais_mapping, split_hais_csv

    spark, settings = env
    s = replace(settings, lakehouse_uri=f"file://{tmp_path}", hais_delimiter=";", hais_header=True)
    lines = [
        ("mmsi;date_time_utc;lat;lon;sog", "a.csv", 1),
        ("257000001;2026-12-18 10:00:00;60.39;5.32;12.5", "a.csv", 2),
        ('\ufeff"MMSI";"Lat";"Lon";"Date_Time_UTC"', "b.csv", 1),
        ("257000002;58.97;5.73;2026-12-18 11:00:00", "b.csv", 2),
    ]
    now = datetime.now(UTC)
    bronze = spark.createDataFrame(
        [(raw, f, n, now) for raw, f, n in lines], "raw string, _source_file string, _line long, _ingested_at timestamp"
    )
    bronze.write.format("delta").save(s.bronze("hais"))
    batch = bronze.where("NOT (_source_file = 'b.csv' AND _line = 1)")

    split = split_hais_csv(spark, s, batch)
    rows = {r["_source_file"]: r for r in split.collect()}
    assert set(rows) == {"a.csv", "b.csv"}
    assert (rows["a.csv"]["lat"], rows["a.csv"]["date_time_utc"]) == ("60.39", "2026-12-18 10:00:00")
    assert (rows["b.csv"]["mmsi"], rows["b.csv"]["lon"], rows["b.csv"]["sog"]) == ("257000002", "5.73", None)
    assert {"mmsi", "ts", "lat", "lon"} <= set(hais_mapping(split.columns)[0])


def test_kystinfo_bronze_keeps_source_and_ingestion_time(env) -> None:
    from ingestion.kystinfo_loader import SCHEMAS, bronze_frame

    spark, _ = env
    row = {"port_id": "NOBGO", "name": "Bergen", "lat": 60.395, "lon": 5.32, "radius_nm": 1.5, "aliases": ["BERGEN"]}
    df = spark.createDataFrame([[row[f.name] for f in SCHEMAS["ports"].fields]], SCHEMAS["ports"])
    out = bronze_frame(df, "ports").collect()[0]
    assert out["_source"] == "kystinfo/ssn_ispshavneanlegg.geojson"
    assert out["_ingested_at"] is not None and out["port_id"] == "NOBGO"


def test_weather_join_finds_the_nearest_station_across_grid_cells(env) -> None:
    from ml.dataset import CELL_LAT, add_weather

    spark, _ = env
    ts = datetime(2026, 12, 10, 12, 15, tzinfo=UTC)
    edge = 121 * CELL_LAT  # 60.5 deg N: the position sits just south of a cell edge
    rows = spark.createDataFrame(
        [("v1", ts, edge - 0.01, 5.0)], "voyage_id string, ts timestamp, lat double, lon double"
    )
    stations = spark.createDataFrame(
        [("NEAR", edge + 0.05, 5.0), ("SAME_CELL", edge - 0.2, 5.0), ("FAR", edge + 0.7, 5.0)],
        "station_id string, lat double, lon double",
    )
    weather = spark.createDataFrame(
        [
            (s, "wind_speed", v, datetime(2026, 12, 10, 12, 0, tzinfo=UTC))
            for s, v in (("NEAR", 1.0), ("SAME_CELL", 2.0), ("FAR", 3.0))
        ],
        "station_id string, element string, value double, observed_at timestamp",
    )
    assert add_weather(rows, stations, weather).first()["wind_speed"] == 1.0  # 3.6 nm away, in the next cell
    only_far = stations.where("station_id = 'FAR'")  # 42 nm: beyond the 30 nm limit
    assert add_weather(rows, only_far, weather).first()["wind_speed"] is None


def test_ais_eta_baseline_ignores_reports_for_another_port(env) -> None:
    from ml.dataset import add_ais_eta

    spark, _ = env
    ts = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
    rows = spark.createDataFrame(
        [("v1", ts, CARGO, "NOBGO", ts - timedelta(hours=2))],
        "voyage_id string, ts timestamp, mmsi long, port_id string, departed_at timestamp",
    )

    def reports(destination: str, eta=ts + timedelta(hours=4)):
        return spark.createDataFrame(
            [(CARGO, ts - timedelta(hours=3), destination, eta)],
            "mmsi long, reported_at timestamp, destination string, ais_eta timestamp",
        )

    aliases = {"BERGEN": "NOBGO", "OSLO": "NOOSL"}
    assert add_ais_eta(rows, reports("OSLO"), aliases).first()["ais_eta_min"] is None
    assert add_ais_eta(rows, reports("BERGEN"), aliases).first()["ais_eta_min"] == 240.0
    # Stale crew ETAs are not forecasts: already passed, or weeks ahead
    assert add_ais_eta(rows, reports("BERGEN", ts - timedelta(hours=5)), aliases).first()["ais_eta_min"] is None
    assert add_ais_eta(rows, reports("BERGEN", ts + timedelta(days=40)), aliases).first()["ais_eta_min"] is None
