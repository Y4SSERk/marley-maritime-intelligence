"""MET Norway Frost -> bronze.frost_observations and bronze.frost_sources.

Bronze keeps the raw JSON responses; flattening into rows happens in Silver.
One run loads one UTC day; re-running the same day replaces that day's partition.

Usage:
  python -m ingestion.frost_loader --date 2026-12-01
  python -m ingestion.frost_loader --list-stations      # helper for choosing stations
"""

from __future__ import annotations

import argparse
import json
import logging
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import requests
import yaml
from pyspark.sql import SparkSession
from pyspark.sql import types as T

from .common.settings import PIPELINES_DIR, Settings
from .common.spark import get_spark, replace_partition

log = logging.getLogger("frost_loader")

FROST = "https://frost.met.no"
CONFIG_PATH = PIPELINES_DIR / "config" / "frost.yaml"
# Rough bounding polygon of Norwegian coastal waters (lon lat), for --list-stations.
NORWAY_POLYGON = "POLYGON((4 57.5, 31.5 57.5, 31.5 71.5, 4 71.5, 4 57.5))"

RAW_SCHEMA = T.StructType(
    [
        T.StructField("request_id", T.StringType(), False),
        T.StructField("endpoint", T.StringType(), False),
        T.StructField("params", T.StringType(), False),
        T.StructField("http_status", T.IntegerType(), False),
        T.StructField("response_json", T.StringType(), True),
        T.StructField("fetched_at", T.TimestampType(), False),
        T.StructField("window_date", T.StringType(), False),
    ]
)


@dataclass(frozen=True)
class FrostConfig:
    stations: list[str]
    elements: list[str]
    stations_per_request: int

    @classmethod
    def load(cls, path: Path = CONFIG_PATH) -> FrostConfig:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
        return cls(
            stations=[str(s) for s in raw["stations"]],
            elements=[str(e) for e in raw["elements"]],
            stations_per_request=int(raw.get("stations_per_request", 20)),
        )


class FrostClient:
    def __init__(self, client_id: str) -> None:
        if not client_id:
            raise RuntimeError("FROST_CLIENT_ID is not set (see .env.example)")
        self.session = requests.Session()
        self.session.auth = (client_id, "")  # Frost: client ID as user name, empty password

    def get(self, path: str, params: dict[str, str]) -> requests.Response:
        """GET with retries on rate limiting and server errors. 404 means 'no data' and is returned."""
        response: requests.Response | None = None
        for attempt in range(5):
            response = self.session.get(f"{FROST}{path}", params=params, timeout=60)
            if response.status_code not in (429, 500, 502, 503, 504):
                return response
            wait = 2**attempt
            log.warning("Frost %s returned %s, retrying in %ss", path, response.status_code, wait)
            time.sleep(wait)
        assert response is not None
        return response


def _chunks(items: list[str], size: int) -> list[list[str]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def _row(endpoint: str, params: dict[str, str], response: requests.Response, window: date) -> dict[str, Any]:
    if response.status_code not in (200, 404):
        raise RuntimeError(f"Frost {endpoint} failed ({response.status_code}): {response.text[:500]}")
    return {
        "request_id": str(uuid.uuid4()),
        "endpoint": endpoint,
        "params": json.dumps(params, sort_keys=True),
        "http_status": response.status_code,
        "response_json": response.text,
        "fetched_at": datetime.now(UTC).replace(tzinfo=None),
        "window_date": window.isoformat(),
    }


def fetch_day(client: FrostClient, config: FrostConfig, day: date) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    reference_time = f"{start:%Y-%m-%dT%H:%M:%SZ}/{start + timedelta(days=1):%Y-%m-%dT%H:%M:%SZ}"

    observations = []
    for group in _chunks(config.stations, config.stations_per_request):
        params = {"sources": ",".join(group), "elements": ",".join(config.elements), "referencetime": reference_time}
        response = client.get("/observations/v0.jsonld", params)
        log.info("observations %s -> HTTP %s", group, response.status_code)
        observations.append(_row("observations", params, response, day))

    # Station metadata (coordinates) is needed for the spatial weather join in Silver/Gold.
    params = {"ids": ",".join(config.stations), "fields": "id,name,geometry,masl,validFrom,validTo"}
    sources = [_row("sources", params, client.get("/sources/v0.jsonld", params), day)]
    return observations, sources


def list_stations(client: FrostClient) -> None:
    params = {"types": "SensorSystem", "geometry": NORWAY_POLYGON, "fields": "id,name,geometry"}
    response = client.get("/sources/v0.jsonld", params)
    response.raise_for_status()
    for source in response.json().get("data", []):
        lon, lat = (source.get("geometry") or {}).get("coordinates", [None, None])
        print(f"{source['id']:<10} {lat!s:>10} {lon!s:>10}  {source.get('name', '')}")


def write(spark: SparkSession, settings: Settings, rows: list[dict[str, Any]], table: str, day: date) -> None:
    df = spark.createDataFrame(rows, schema=RAW_SCHEMA)
    replace_partition(spark, df, settings.bronze(table), "window_date", day.isoformat())
    log.info("Wrote %d responses to bronze.%s for %s", len(rows), table, day)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--date", type=date.fromisoformat, help="UTC day to load (default: yesterday)")
    parser.add_argument("--list-stations", action="store_true", help="print Frost stations in Norway and exit")
    args = parser.parse_args()

    settings = Settings.from_env()
    client = FrostClient(settings.frost_client_id)
    if args.list_stations:
        list_stations(client)
        return

    day: date = args.date or (datetime.now(UTC).date() - timedelta(days=1))
    observations, sources = fetch_day(client, FrostConfig.load(), day)

    spark = get_spark("frost_to_bronze", settings)
    try:
        write(spark, settings, observations, "frost_observations", day)
        write(spark, settings, sources, "frost_sources", day)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
