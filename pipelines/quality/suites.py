"""Expectation suites, one per gated table. Thresholds come from transform/rules.py.

Bronze  -> schema and completeness
Silver  -> valid MMSI, coordinates, speed and timestamps; unique keys
Gold    -> join coverage (warnings) and feature ranges
"""

from __future__ import annotations

import great_expectations as gx

from transform import rules

from .gates import WARNING, Check

E = gx.expectations
VESSEL_TYPES = ["cargo", "tanker", "passenger", "fishing", "high_speed", "service", "leisure", "other", "unknown"]
WEATHER_CONDITIONS = ["calm", "moderate", "strong", "gale", "unknown"]
MAX_VOYAGE_MIN = 14 * 24 * 60.0


def _exist(*columns: str) -> list[Check]:
    return [Check(lambda c=c: E.ExpectColumnToExist(column=c)) for c in columns]


def _not_null(*columns: str) -> list[Check]:
    return [Check(lambda c=c: E.ExpectColumnValuesToNotBeNull(column=c)) for c in columns]


# ---------------------------------------------------------------- Bronze


def bronze_ais_raw() -> list[Check]:
    return [
        *_exist("raw", "source", "station", "license", "observed_at", "received_at", "kafka_partition",
                "kafka_offset", "_ingested_at"),  # fmt: skip
        *_not_null("raw", "kafka_partition", "kafka_offset"),
        Check(lambda: E.ExpectColumnValuesToNotBeNull(column="observed_at", mostly=0.99)),
        # Most lines must be AIS sentences (optionally behind a tag block).
        Check(lambda: E.ExpectColumnValuesToMatchRegex(column="raw", regex=r"^(\\[^\\]*\\)?[!$][A-Z]{2}VD[MO],",
                                                       mostly=0.95)),  # fmt: skip
        Check(lambda: E.ExpectCompoundColumnsToBeUnique(column_list=["kafka_partition", "kafka_offset"])),
    ]


def bronze_hais(columns: list[str]) -> list[Check]:
    """``columns``: the Bronze columns the Silver mapping uses (see config/hais.yaml)."""
    return [*_exist("_source_file", "_ingested_at", *columns), *_not_null("_source_file")]


def bronze_frost_observations() -> list[Check]:
    return [
        *_exist("request_id", "http_status", "response_json", "window_date"),
        *_not_null("request_id", "window_date"),
        Check(lambda: E.ExpectColumnValuesToBeInSet(column="http_status", value_set=[200, 404])),
        Check(lambda: E.ExpectColumnValuesToNotBeNull(column="response_json")),
    ]


# ---------------------------------------------------------------- Silver


def silver_positions() -> list[Check]:
    return [
        *_not_null("mmsi", "ts", "lat", "lon", "slot", "ts_date", "source"),
        Check(lambda: E.ExpectColumnValuesToBeBetween(column="mmsi", min_value=rules.MMSI_MIN,
                                                      max_value=rules.MMSI_MAX)),  # fmt: skip
        Check(lambda: E.ExpectColumnValuesToBeBetween(column="lat", min_value=-90, max_value=90)),
        Check(lambda: E.ExpectColumnValuesToBeBetween(column="lon", min_value=-180, max_value=180)),
        Check(lambda: E.ExpectColumnValuesToBeBetween(column="sog", min_value=0, max_value=rules.MAX_SOG_KN)),
        Check(lambda: E.ExpectColumnValuesToBeBetween(column="cog", min_value=0, max_value=360, strict_max=True)),
        Check(lambda: E.ExpectColumnValuesToBeInSet(column="source", value_set=["live", "hais"])),
        Check(lambda: E.ExpectCompoundColumnsToBeUnique(column_list=["mmsi", "slot"])),
    ]


def silver_static() -> list[Check]:
    return [
        *_not_null("mmsi", "updated_at", "vessel_type"),
        Check(lambda: E.ExpectColumnValuesToBeUnique(column="mmsi")),
        Check(lambda: E.ExpectColumnValuesToBeInSet(column="vessel_type", value_set=VESSEL_TYPES)),
        Check(lambda: E.ExpectColumnValuesToBeBetween(column="length", min_value=1, max_value=500), WARNING),
        Check(lambda: E.ExpectColumnValuesToBeBetween(column="draught", min_value=0, max_value=30), WARNING),
    ]


def silver_weather() -> list[Check]:
    return [
        *_not_null("station_id", "element", "observed_at", "obs_date"),
        Check(lambda: E.ExpectCompoundColumnsToBeUnique(column_list=["station_id", "element", "observed_at"])),
        Check(lambda: E.ExpectColumnValuesToNotBeNull(column="value", mostly=0.99), WARNING),
        Check(lambda: E.ExpectColumnValuesToNotBeNull(column="lat", mostly=0.99), WARNING),
    ]


def silver_voyages() -> list[Check]:
    return [
        *_not_null("voyage_id", "mmsi", "port_id", "arrived_at", "arrived_date"),
        Check(lambda: E.ExpectColumnValuesToBeUnique(column="voyage_id")),
        Check(lambda: E.ExpectColumnValuesToBeBetween(column="duration_min", min_value=0, max_value=MAX_VOYAGE_MIN)),
        Check(lambda: E.ExpectColumnValuesToBeBetween(column="dwell_min", min_value=0)),
        Check(lambda: E.ExpectColumnValuesToBeBetween(column="distance_nm", min_value=0, max_value=3000)),
        Check(lambda: E.ExpectColumnPairValuesAToBeGreaterThanB(column_A="arrived_at", column_B="departed_at",
                                                                 ignore_row_if="either_value_is_missing")),  # fmt: skip
    ]


# ---------------------------------------------------------------- Gold


def gold_port_arrivals() -> list[Check]:
    return [
        *_not_null("voyage_id", "port_id", "mmsi", "arrived_at", "arrival_date", "vessel_type", "weather_condition"),
        Check(lambda: E.ExpectColumnValuesToBeUnique(column="voyage_id")),
        Check(lambda: E.ExpectColumnValuesToBeInSet(column="vessel_type", value_set=VESSEL_TYPES)),
        Check(lambda: E.ExpectColumnValuesToBeInSet(column="weather_condition", value_set=WEATHER_CONDITIONS)),
        Check(lambda: E.ExpectColumnValuesToBeBetween(column="duration_min", min_value=0, max_value=MAX_VOYAGE_MIN)),
        Check(lambda: E.ExpectColumnValuesToBeBetween(column="wind_speed", min_value=0, max_value=75)),
        Check(lambda: E.ExpectColumnValuesToBeBetween(column="arrival_hour", min_value=0, max_value=23)),
        # Join coverage: recorded on the dashboard, does not block the batch.
        Check(lambda: E.ExpectColumnValuesToNotBeInSet(column="vessel_type", value_set=["unknown"], mostly=0.5),
              WARNING),  # fmt: skip
        Check(lambda: E.ExpectColumnValuesToNotBeNull(column="wind_speed", mostly=0.5), WARNING),
        Check(lambda: E.ExpectColumnValuesToNotBeNull(column="port_name"), WARNING),
    ]


def gold_arrival_cube() -> list[Check]:
    return [
        *_not_null("port_id", "vessel_type", "arrival_month", "weather_condition", "arrivals"),
        Check(lambda: E.ExpectColumnValuesToBeBetween(column="arrivals", min_value=1)),
        Check(lambda: E.ExpectCompoundColumnsToBeUnique(
            column_list=["port_id", "vessel_type", "arrival_month", "weather_condition"])),  # fmt: skip
    ]
