# Silver and Gold jobs (Spark) — TODO

**Input:** the Bronze tables at `s3a://lakehouse/bronze/`:

| table | content |
|---|---|
| `ais_raw` | NMEA lines from the live Open Waters stream, with `source`, `station` and `license` per line, plus Kafka partition and offset |
| `hais` | historical export, all columns as strings, `_source_file` |
| `frost_observations` | raw JSON responses, one row per request, `window_date` |
| `frost_sources` | raw station metadata responses |
| `ports` | ports reference |

**Silver:** decode and deduplicate positions, then reconstruct voyages and actual arrivals.

**Gold:** the feature table, port arrival aggregates and the OLAP cube.

**Publish to PostgreSQL:** `serving.port_arrivals` and `serving.weather_latest`.

Use `ingestion.common.spark.get_spark` for the session (Delta and S3A are already configured).
