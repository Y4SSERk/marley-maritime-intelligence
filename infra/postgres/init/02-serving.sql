-- Serving schema: what the API, the agent, Superset and Grafana read.
-- Speed-layer tables are written by Kafka Connect (JDBC sink, upsert mode); column names
-- must match the Kafka Connect record fields exactly. Batch tables are written from Gold.

CREATE SCHEMA IF NOT EXISTS serving;
CREATE SCHEMA IF NOT EXISTS ref;

-- ---------------------------------------------------------------- speed layer (Kafka Connect)

-- Position history, used for vessel tracks. Topic: ais.positions. The API keeps 3 days (app/housekeeping.py).
CREATE TABLE IF NOT EXISTS serving.ais_positions (
    mmsi        bigint           NOT NULL,
    ts          timestamptz      NOT NULL,  -- receiver timestamp (tag block c:)
    lat         double precision NOT NULL,
    lon         double precision NOT NULL,
    sog         double precision,           -- knots
    cog         double precision,           -- degrees
    heading     integer,
    nav_status  integer,
    msg_type    integer          NOT NULL,
    received_at timestamptz      NOT NULL,  -- producer wall clock
    PRIMARY KEY (mmsi, ts)
);
CREATE INDEX IF NOT EXISTS ais_positions_ts_idx ON serving.ais_positions (ts);

-- Last known position per vessel. Topic: ais.positions.
CREATE TABLE IF NOT EXISTS serving.vessel_latest (
    mmsi        bigint PRIMARY KEY,
    ts          timestamptz      NOT NULL,
    lat         double precision NOT NULL,
    lon         double precision NOT NULL,
    sog         double precision,
    cog         double precision,
    heading     integer,
    nav_status  integer,
    msg_type    integer          NOT NULL,
    received_at timestamptz      NOT NULL
);
CREATE INDEX IF NOT EXISTS vessel_latest_received_idx ON serving.vessel_latest (received_at);
CREATE INDEX IF NOT EXISTS vessel_latest_ts_idx ON serving.vessel_latest (ts);

-- Static and voyage data (AIS message type 5). Topic: ais.static.
CREATE TABLE IF NOT EXISTS serving.vessel_static (
    mmsi        bigint PRIMARY KEY,
    imo         bigint,
    call_sign   text,
    name        text,
    ship_type   integer,
    length      double precision,  -- metres (to_bow + to_stern)
    beam        double precision,  -- metres (to_port + to_starboard)
    draught     double precision,  -- metres
    destination text,              -- free text typed by the crew
    ais_eta     timestamptz,       -- crew-reported ETA, year inferred
    updated_at  timestamptz NOT NULL
);

-- Latest ETA prediction per vessel. Topic: eta.predictions (written by the stream processor).
CREATE TABLE IF NOT EXISTS serving.eta_predictions (
    mmsi                bigint PRIMARY KEY,
    predicted_at        timestamptz NOT NULL,
    destination_port_id text,
    eta_predicted       timestamptz,
    minutes_remaining   double precision,
    ais_eta             timestamptz,
    model_name          text,
    model_version       text,
    factors             jsonb      -- main drivers of this prediction (FR-11)
);
CREATE INDEX IF NOT EXISTS eta_predictions_port_idx ON serving.eta_predictions (destination_port_id, eta_predicted);

-- Every prediction, kept to compare against actual arrivals (FR-10).
CREATE TABLE IF NOT EXISTS serving.eta_predictions_history (
    mmsi                bigint      NOT NULL,
    predicted_at        timestamptz NOT NULL,
    destination_port_id text,
    eta_predicted       timestamptz,
    minutes_remaining   double precision,
    ais_eta             timestamptz,
    model_name          text,
    model_version       text,
    factors             jsonb,
    PRIMARY KEY (mmsi, predicted_at)
);
-- The hourly pruning (app/housekeeping.py) and the Gold reconciliation filter on predicted_at alone.
CREATE INDEX IF NOT EXISTS eta_predictions_history_predicted_idx ON serving.eta_predictions_history (predicted_at);

-- ---------------------------------------------------------------- batch layer (from Gold)

-- Actual arrivals detected in Silver voyages.
CREATE TABLE IF NOT EXISTS serving.port_arrivals (
    port_id    text        NOT NULL,
    mmsi       bigint      NOT NULL,
    arrived_at timestamptz NOT NULL,
    voyage_id  text,
    PRIMARY KEY (port_id, mmsi, arrived_at)
);

-- Latest observation per Frost station and element.
CREATE TABLE IF NOT EXISTS serving.weather_latest (
    station_id  text             NOT NULL,
    element     text             NOT NULL,
    observed_at timestamptz      NOT NULL,
    value       double precision,
    unit        text,
    lat         double precision NOT NULL,
    lon         double precision NOT NULL,
    PRIMARY KEY (station_id, element)
);

-- Gold aggregates, data-quality results and serving.model_metrics: see 03-batch.sql.

-- ---------------------------------------------------------------- reference data

-- Reference layers from Kystverket Kystinfo (pipelines/reference/kystinfo), loaded by
-- pipelines/ingestion/kystinfo_loader.py. All coordinates are WGS 84 (EPSG:4326);
-- geometries are GeoJSON with [lon, lat] order. No PostGIS: bbox columns allow a cheap prefilter.

-- One row per UN/LOCODE port, derived from its ISPS facilities.
CREATE TABLE IF NOT EXISTS ref.ports (
    port_id   text PRIMARY KEY,              -- UN/LOCODE, e.g. NOBGO
    name      text             NOT NULL,
    lat       double precision NOT NULL,     -- centre of the main harbour
    lon       double precision NOT NULL,
    radius_nm double precision NOT NULL,     -- port area radius used for arrival detection
    aliases   text[]           NOT NULL      -- upper-case strings matched against AIS destination
);

-- ISPS port facilities (terminals). A port can have facilities far from its centre
-- (e.g. NOBGO reaches Austevoll), so arrival can also be detected per facility.
CREATE TABLE IF NOT EXISTS ref.port_facilities (
    facility_id text PRIMARY KEY,            -- e.g. NOBGO-0001
    port_id     text             NOT NULL,   -- UN/LOCODE prefix of facility_id
    name        text             NOT NULL,
    harbour     text,
    operator    text,
    functions   text[]           NOT NULL,   -- e.g. {Bulk,Container}
    cruise      boolean          NOT NULL,
    lat         double precision NOT NULL,
    lon         double precision NOT NULL
);
CREATE INDEX IF NOT EXISTS port_facilities_port_idx ON ref.port_facilities (port_id);

-- Main (Hovedled) and secondary (Biled) fairways.
CREATE TABLE IF NOT EXISTS ref.fairways (
    fairway_id     integer PRIMARY KEY,
    name           text,
    fairway_type   text             NOT NULL, -- Hovedled | Biled
    fairway_number text,
    geom           jsonb            NOT NULL, -- GeoJSON LineString
    length_nm      double precision NOT NULL,
    min_lat double precision NOT NULL, min_lon double precision NOT NULL,
    max_lat double precision NOT NULL, max_lon double precision NOT NULL
);

-- Anchorage areas: a vessel stopped inside one is waiting, not arrived.
CREATE TABLE IF NOT EXISTS ref.anchorages (
    anchorage_id   integer PRIMARY KEY,
    name           text,
    municipality   text,
    max_vessel     text,                      -- free text from Kystverket, e.g. "103 m, ..."
    classification smallint,                  -- 1 = heavily used (national ports) .. 3 = strategic along fairways
    geom           jsonb            NOT NULL, -- GeoJSON Polygon
    min_lat double precision NOT NULL, min_lon double precision NOT NULL,
    max_lat double precision NOT NULL, max_lon double precision NOT NULL
);
