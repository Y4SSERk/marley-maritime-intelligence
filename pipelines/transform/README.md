# Silver and Gold jobs (Spark)

Spark in local mode, one script per job, run by the `marley_pipeline` DAG (or by hand with
`docker compose exec airflow python -m transform.<job>`). Thresholds and business rules live in
[`rules.py`](rules.py); quality gates in [`../quality`](../quality).

```
bronze.ais_raw ──┐                      ┌─> silver.ais_positions ──> silver.voyages ──┐
bronze.hais ─────┴─> silver_ais ────────┴─> silver.vessel_static ─────────────────────┤
bronze.frost_* ────> silver_weather ────> silver.weather_observations / _stations ────┼─> gold ─> gold.* + serving.*
bronze.kystinfo_ports (ports, aliases) ───────────────────────────────────────────────┘
```

| job | reads | writes | mode |
|---|---|---|---|
| `silver_ais` | `bronze.ais_raw`, `bronze.hais` | `silver.ais_positions`, `silver.vessel_static`, `silver.ais_eta_reports`, `quarantine/silver_ais_positions_rejected` | incremental (watermark on Bronze `_ingested_at`), merge |
| `silver_weather` | `bronze.frost_observations`, `bronze.frost_sources` | `silver.weather_observations`, `silver.weather_stations` | incremental (watermark on `fetched_at`), merge |
| `silver_voyages` | `silver.ais_positions`, `bronze.kystinfo_ports` | `silver.voyages` | rebuilds arrivals from the earliest changed day; `--full` rebuilds all |
| `gold` | Silver tables, `serving.eta_predictions_history` (speed layer) | `gold.port_arrivals`, `gold.port_arrivals_daily`, `gold.arrival_cube`, `gold.eta_reconciliation`; publishes `serving.port_arrivals`, `serving.port_arrivals_daily`, `serving.arrival_cube`, `serving.eta_reconciliation`, `serving.weather_latest` | full rebuild |
| `maintenance` | every Delta table | GDPR retention (rows older than 365 days deleted from Bronze, Silver, quarantine), then `OPTIMIZE` and `VACUUM` keeping 30 days of versions | weekly, in `marley_pipeline` (Sunday) |

Watermarks are stored in `s3a://lakehouse/_state/watermarks`. To reprocess a source from scratch,
delete its row there (or the whole table) and run the DAG with `full_rebuild`.

## Silver tables

**`silver.ais_positions`** (partitioned by `ts_date`): one position per vessel per 30 s slot.
`mmsi`, `ts` (receiver time, UTC), `lat`, `lon`, `sog` (kn), `cog`, `heading`, `nav_status`, `msg_type`,
`source` (`live` | `hais`), `feed` (Open Waters feed or `kystverket-hais`), `license`, `slot`, `_loaded_at`.
Multi-part NMEA messages are reassembled; AIS "not available" values are null. Rows with an invalid
MMSI (not 200000000–799999999), timestamp, position or speed (> 60 kn) go to the rejected quarantine
table with a `reject_reason`.

**`silver.vessel_static`**: latest type 5 data per vessel: `imo`, `call_sign`, `name`, `ship_type`,
`vessel_type` (group, see `rules.vessel_type`), `length`, `beam`, `draught`, `destination`,
`destination_port_id` (crew-typed destination matched to a UN/LOCODE through `ref.ports.aliases`),
`ais_eta`, `updated_at`.

**`silver.ais_eta_reports`**: when each vessel first reported each (destination, AIS ETA): `mmsi`, `reported_at`,
`destination`, `ais_eta`. The history behind the ETA model's crew-ETA baseline.

**`silver.weather_observations`** (partitioned by `obs_date`): `station_id`, `element`, `observed_at`,
`value`, `unit`, `time_resolution`, `lat`, `lon`. **`silver.weather_stations`**: `station_id`, `name`,
`lat`, `lon`, `masl`.

**`silver.voyages`**: one row per detected arrival (rules in the docstring of
[`silver_voyages.py`](silver_voyages.py)): `voyage_id`, `mmsi`, `port_id` (arrival port),
`arrived_at` (first stopped position in the port), `entered_port_at`, `left_at`, `dwell_min`,
`origin_port_id`, `departed_at`, `duration_min`, `distance_nm`, `n_positions`, `source`,
`arrived_date`. Origin fields are null when the vessel's previous stop is not in the same unbroken
track. **These are the training labels**: the minutes remaining at a position are
`arrived_at - ts` for the positions of that vessel between `departed_at` and `arrived_at`.

## Gold tables

**`gold.port_arrivals`**: Silver voyages joined with vessel data and the weather at the port when the
vessel arrived (nearest Frost station within 30 nm, observation within 90 min). Adds `port_name`,
`vessel_type`, `length`, `draught`, `station_id`, `wind_speed`, `weather_condition` (Beaufort classes:
calm / moderate / strong / gale / unknown), `arrival_date`, `arrival_month`, `arrival_hour`,
`day_of_week`, `season`. Leisure craft are excluded (GDPR; `GOLD_EXCLUDE_LEISURE=false` keeps them).

**`gold.port_arrivals_daily`**: arrivals, vessels, average voyage and dwell time and wind per port,
day and vessel type.

**`gold.arrival_cube`**: Spark SQL `GROUP BY CUBE` over port × vessel type × month × weather
([`sql/arrival_cube.sql`](sql/arrival_cube.sql)); `'ALL'` marks a total and `grouping_level` is the
Spark `GROUPING_ID` (0 = finest cells, 15 = grand total). Example in Superset:

```sql
SELECT port_name, weather_condition, arrivals, avg_voyage_min
FROM serving.arrival_cube
WHERE vessel_type = 'ALL' AND arrival_month = 'ALL' AND port_id <> 'ALL' AND weather_condition <> 'ALL';
```

The ETA **feature table** (`gold.eta_features`) belongs to the ML workstream: [`ml/dataset.py`](../../ml/dataset.py)
rebuilds it from Silver at each training run (see [`ml/README.md`](../../ml/README.md)).

## Tests

`pipelines/tests/test_spark_pipeline.py` runs every job end to end on synthetic AIS (a cargo ship
sailing Stavanger → Bergen, a pleasure craft, a duplicate and an invalid message) with Delta on local
disk; see the command in the [main README](../../README.md#tests).
