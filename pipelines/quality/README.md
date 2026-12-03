# Data quality (Great Expectations)

Gates between the medallion layers, run inside the Spark jobs before anything is written:

| gate | suite (`suites.py`) | checks |
|---|---|---|
| Bronze → Silver | `bronze_ais_raw`, `bronze_hais`, `bronze_frost_observations` | schema (expected columns), completeness (no null keys), AIS sentence format, unique Kafka offsets, Frost HTTP status |
| Silver | `silver_positions`, `silver_static`, `silver_weather`, `silver_voyages` | valid MMSI, coordinates, speed, course and timestamps; unique keys; voyage durations and distances in range, arrival after departure |
| Gold | `gold_port_arrivals`, `gold_arrival_cube` | feature ranges (wind, durations, hours), allowed categories, unique keys; **join coverage** with vessel data and weather (warnings) |

**Severity.** A `critical` expectation (default) blocks the batch; a `warning` (join coverage, unusual
vessel dimensions) is recorded but lets the batch through.

**Failed batch.** `gates.enforce` writes the whole batch to `s3a://lakehouse/quarantine/<layer>_<table>`
(with `_dq_run_id`), not to its target, and the job exits with code 2, so the Airflow task fails and
downstream tasks do not run. The watermark moves past the batch, so the next run continues with new
data; fix the cause, then reload the quarantined rows if needed. Individual invalid AIS rows are
filtered before the Silver gate and kept in `quarantine/silver_ais_positions_rejected` with a
`reject_reason`.

**Dashboard.** Every gate run is recorded in PostgreSQL (`infra/postgres/init/03-batch.sql`):

- `serving.dq_runs`: one row per gate run: table, rows, failed critical / warning expectations,
  success, quarantine path.
- `serving.dq_results`: one row per expectation: type, column, unexpected count and percent, details.

```sql
-- pass rate per table over the last 7 days
SELECT table_name, count(*) AS runs, avg(success::int) AS pass_rate, sum(row_count) AS rows
FROM serving.dq_runs WHERE checked_at > now() - interval '7 days' GROUP BY table_name;
```

GX runs in ephemeral mode (suites are code, versioned in Git) with analytics disabled.
