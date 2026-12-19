-- Batch layer serving tables: Gold aggregates, data quality results, model monitoring.
-- Idempotent: runs on a fresh database (docker-entrypoint-initdb.d) and again at the start of
-- every marley_pipeline DAG run (task ensure_serving_schema), which upgrades an existing database.
-- Written by the Spark jobs in pipelines/transform and pipelines/quality (truncate + insert).

-- ---------------------------------------------------------------- Gold arrivals

-- serving.port_arrivals (02-serving.sql) gains the Gold arrival details.
ALTER TABLE serving.port_arrivals
    ADD COLUMN IF NOT EXISTS origin_port_id    text,
    ADD COLUMN IF NOT EXISTS departed_at       timestamptz,
    ADD COLUMN IF NOT EXISTS duration_min      double precision,  -- departure -> arrival
    ADD COLUMN IF NOT EXISTS distance_nm       double precision,  -- sailed track length
    ADD COLUMN IF NOT EXISTS dwell_min         double precision,  -- time stopped in port
    ADD COLUMN IF NOT EXISTS ship_type         integer,
    ADD COLUMN IF NOT EXISTS vessel_type       text,              -- cargo | tanker | passenger | ...
    ADD COLUMN IF NOT EXISTS length            double precision,
    ADD COLUMN IF NOT EXISTS wind_speed        double precision,  -- m/s at the nearest Frost station
    ADD COLUMN IF NOT EXISTS weather_condition text,              -- calm | moderate | strong | gale | unknown
    ADD COLUMN IF NOT EXISTS source            text;              -- live | hais
CREATE INDEX IF NOT EXISTS port_arrivals_arrived_idx ON serving.port_arrivals (arrived_at);
CREATE INDEX IF NOT EXISTS port_arrivals_mmsi_idx ON serving.port_arrivals (mmsi, arrived_at);

-- Arrivals per port, day and vessel type (gold.port_arrivals_daily).
CREATE TABLE IF NOT EXISTS serving.port_arrivals_daily (
    port_id        text    NOT NULL,
    port_name      text,
    arrival_date   date    NOT NULL,
    vessel_type    text    NOT NULL,
    arrivals       bigint  NOT NULL,
    vessels        bigint  NOT NULL,
    avg_voyage_min double precision,
    avg_dwell_min  double precision,
    avg_wind_speed double precision,
    PRIMARY KEY (port_id, arrival_date, vessel_type)
);

-- OLAP cube (gold.arrival_cube): port x vessel type x month x weather; 'ALL' marks a total.
-- grouping_level is Spark's GROUPING_ID (bit set = dimension summed over; 0 = finest cells, 15 = grand total).
CREATE TABLE IF NOT EXISTS serving.arrival_cube (
    port_id           text    NOT NULL,
    port_name         text,
    vessel_type       text    NOT NULL,
    arrival_month     text    NOT NULL,  -- yyyy-MM
    weather_condition text    NOT NULL,
    grouping_level    integer NOT NULL,
    arrivals          bigint  NOT NULL,
    vessels           bigint  NOT NULL,
    avg_voyage_min    double precision,
    median_voyage_min double precision,
    avg_dwell_min     double precision,
    avg_distance_nm   double precision,
    avg_wind_speed    double precision,
    PRIMARY KEY (port_id, vessel_type, arrival_month, weather_condition)
);

-- ---------------------------------------------------------------- data quality (Great Expectations)

-- One row per gate run (quality dashboard: pass rate, quarantined batches).
CREATE TABLE IF NOT EXISTS serving.dq_runs (
    run_id          text        PRIMARY KEY,
    checked_at      timestamptz NOT NULL,
    layer           text        NOT NULL,  -- bronze | silver | gold
    table_name      text        NOT NULL,  -- e.g. silver.ais_positions
    row_count       bigint      NOT NULL,
    expectations    integer     NOT NULL,
    failed_critical integer     NOT NULL,
    failed_warning  integer     NOT NULL,
    success         boolean     NOT NULL,
    quarantine_path text                   -- set when the batch was quarantined
);
CREATE INDEX IF NOT EXISTS dq_runs_table_idx ON serving.dq_runs (table_name, checked_at);

-- One row per expectation result.
CREATE TABLE IF NOT EXISTS serving.dq_results (
    run_id             text        NOT NULL,
    checked_at         timestamptz NOT NULL,
    layer              text        NOT NULL,
    table_name         text        NOT NULL,
    expectation        text        NOT NULL,  -- e.g. expect_column_values_to_be_between
    column_name        text,
    severity           text        NOT NULL,  -- critical (blocks the batch) | warning
    success            boolean     NOT NULL,
    element_count      bigint,
    unexpected_count   bigint,
    unexpected_percent double precision,
    details            jsonb
);
CREATE INDEX IF NOT EXISTS dq_results_run_idx ON serving.dq_results (run_id);
CREATE INDEX IF NOT EXISTS dq_results_table_idx ON serving.dq_results (table_name, checked_at);

-- ---------------------------------------------------------------- model monitoring

-- Lambda reconciliation (gold.eta_reconciliation): each live ETA from the speed layer next to the actual
-- arrival detected by the batch layer, last 14 days. Drift monitoring aggregates it.
CREATE TABLE IF NOT EXISTS serving.eta_reconciliation (
    mmsi          bigint      NOT NULL,
    predicted_at  timestamptz NOT NULL,
    port_id       text,
    vessel_type   text,
    model_version text,
    predicted_min double precision NOT NULL,  -- speed layer: minutes remaining when predicted
    arrived_at    timestamptz,                -- batch layer: first actual arrival at that port within 72 h
    voyage_id     text,
    actual_min    double precision,           -- arrived_at - predicted_at
    error_min     double precision,           -- predicted_min - actual_min
    status        text        NOT NULL,       -- arrived | pending | no_arrival
    PRIMARY KEY (mmsi, predicted_at)
);
CREATE INDEX IF NOT EXISTS eta_reconciliation_predicted_idx ON serving.eta_reconciliation (predicted_at);

-- Live ETA accuracy against actual arrivals, written daily by the marley_pipeline DAG
-- (Grafana drift panel, agent). One row per check.
CREATE TABLE IF NOT EXISTS serving.model_metrics (
    computed_at       timestamptz NOT NULL,
    model_name        text        NOT NULL,
    model_version     text,
    window_days       integer     NOT NULL,
    predictions       bigint      NOT NULL,  -- predictions matched to an actual arrival
    mae_min           double precision,      -- rolling MAE of minutes_remaining
    rmse_min          double precision,
    reference_mae_min double precision,      -- test-set MAE of the registered model
    drift             boolean     NOT NULL,  -- rolling MAE above reference x (1 + tolerance)
    retrain_triggered boolean     NOT NULL,
    PRIMARY KEY (model_name, computed_at)
);
