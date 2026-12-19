"""Kystinfo reference layers -> bronze.kystinfo_* (Delta) and PostgreSQL ref.* tables.

Reads the GeoJSON files in pipelines/reference/kystinfo (versioned in Git), reprojects
them to WGS 84 (see ingestion/kystinfo.py) and replaces:
  ref.ports            one row per UN/LOCODE (centre + radius of the main harbour, aliases)
  ref.port_facilities  ISPS port facilities (terminals)
  ref.fairways         main and secondary fairways (GeoJSON LineString)
  ref.anchorages       anchorage areas (GeoJSON Polygon)

Usage:
  python -m ingestion.kystinfo_loader
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from . import kystinfo
from .common.settings import Settings
from .common.spark import get_spark

log = logging.getLogger("kystinfo_loader")


def _f(name: str, kind: T.DataType, nullable: bool = True) -> T.StructField:
    return T.StructField(name, kind, nullable)


BBOX = [_f(c, T.DoubleType(), False) for c in ("min_lat", "min_lon", "max_lat", "max_lon")]
SCHEMAS = {
    "ports": T.StructType(
        [
            _f("port_id", T.StringType(), False),
            _f("name", T.StringType(), False),
            _f("lat", T.DoubleType(), False),
            _f("lon", T.DoubleType(), False),
            _f("radius_nm", T.DoubleType(), False),
            _f("aliases", T.ArrayType(T.StringType(), False), False),
        ]
    ),
    "port_facilities": T.StructType(
        [
            _f("facility_id", T.StringType(), False),
            _f("port_id", T.StringType(), False),
            _f("name", T.StringType(), False),
            _f("harbour", T.StringType()),
            _f("operator", T.StringType()),
            _f("functions", T.ArrayType(T.StringType(), False), False),
            _f("cruise", T.BooleanType(), False),
            _f("lat", T.DoubleType(), False),
            _f("lon", T.DoubleType(), False),
        ]
    ),
    "fairways": T.StructType(
        [
            _f("fairway_id", T.IntegerType(), False),
            _f("name", T.StringType()),
            _f("fairway_type", T.StringType(), False),
            _f("fairway_number", T.StringType()),
            _f("geom", T.StringType(), False),
            _f("length_nm", T.DoubleType(), False),
            *BBOX,
        ]
    ),
    "anchorages": T.StructType(
        [
            _f("anchorage_id", T.IntegerType(), False),
            _f("name", T.StringType()),
            _f("municipality", T.StringType()),
            _f("max_vessel", T.StringType()),
            _f("classification", T.ShortType()),
            _f("geom", T.StringType(), False),
            *BBOX,
        ]
    ),
}


# Bronze keeps where each row came from; ports are derived from the ISPS facilities layer.
SOURCE_FILES = {
    "ports": kystinfo.FACILITIES_FILE,
    "port_facilities": kystinfo.FACILITIES_FILE,
    "fairways": kystinfo.FAIRWAYS_FILE,
    "anchorages": kystinfo.ANCHORAGES_FILE,
}


def bronze_frame(df: DataFrame, table: str) -> DataFrame:
    """Reference rows plus their source file and ingestion time (Bronze only; ref.* keeps the DDL columns)."""
    return df.withColumn("_source", F.lit(f"kystinfo/{SOURCE_FILES[table]}")).withColumn(
        "_ingested_at", F.current_timestamp()
    )


def write(spark: SparkSession, settings: Settings, table: str, rows: list[dict]) -> None:
    df = spark.createDataFrame([[row[f.name] for f in SCHEMAS[table].fields] for row in rows], SCHEMAS[table])
    # Static reference: a full snapshot each time (history kept by Delta time travel).
    bronze_frame(df, table).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        settings.bronze(f"kystinfo_{table}")
    )
    # truncate=true keeps the table definition from infra/postgres/init/02-serving.sql;
    # stringtype=unspecified lets the GeoJSON strings land in jsonb columns.
    df.write.mode("overwrite").option("truncate", "true").jdbc(
        settings.jdbc_url, f"ref.{table}", properties={**settings.jdbc_properties, "stringtype": "unspecified"}
    )
    log.info("Loaded %d rows into ref.%s", len(rows), table)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = Settings.from_env()
    tables = kystinfo.load_all()
    for table, rows in tables.items():
        if not rows:
            raise ValueError(f"No rows parsed for ref.{table} from {kystinfo.KYSTINFO_DIR}")
        kystinfo.check_bounds(table, rows)

    spark = get_spark("kystinfo_reference", settings)
    try:
        for table, rows in tables.items():
            write(spark, settings, table, rows)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
