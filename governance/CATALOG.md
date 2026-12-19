# MARLEY data catalogue

Generated from [`contracts/`](contracts/) by `python governance/catalog.py`. Do not edit by hand.

28 tables. Personal data: the MMSI of leisure craft (see [GDPR register](gdpr/register.md)).

| Table | Layer | Owner | Refresh | Personal data | Retention |
|---|---|---|---|---|---|
| [bronze.ais_raw](#bronzeais_raw) | bronze | data-engineering | daily (marley_pipeline DAG, bronze, reads Kafka topic ais.raw from the last stored offset) | yes | 365 days (purged weekly by transform.maintenance) |
| [bronze.frost_observations](#bronzefrost_observations) | bronze | data-engineering | daily (marley_pipeline DAG, bronze) | no | 365 days (purged weekly by transform.maintenance) |
| [bronze.frost_sources](#bronzefrost_sources) | bronze | data-engineering | daily (marley_pipeline DAG, bronze) | no | 365 days (purged weekly by transform.maintenance) |
| [bronze.hais](#bronzehais) | bronze | data-engineering | daily (marley_pipeline DAG, bronze.hais_topic_to_bronze; reads Kafka topic hais.raw from the last stored offset) | yes | 365 days (purged weekly by transform.maintenance) |
| [silver.ais_eta_reports](#silverais_eta_reports) | silver | data-engineering | daily (marley_pipeline DAG, silver_ais job, merge) | yes | 365 days (purged weekly by transform.maintenance); Delta history for audit |
| [silver.ais_positions](#silverais_positions) | silver | data-engineering | daily (marley_pipeline DAG, incremental merge) | yes | 365 days (purged weekly by transform.maintenance) |
| [silver.vessel_static](#silvervessel_static) | silver | data-engineering | daily (marley_pipeline DAG, merge) | yes | latest record per vessel |
| [silver.voyages](#silvervoyages) | silver | data-engineering | daily (marley_pipeline DAG; rebuilt from the earliest changed day, --full rebuilds all) | yes | 365 days (purged weekly by transform.maintenance) |
| [silver.weather_observations](#silverweather_observations) | silver | data-engineering | daily (marley_pipeline DAG, merge) | no | 365 days (purged weekly by transform.maintenance) |
| [silver.weather_stations](#silverweather_stations) | silver | data-engineering | daily (marley_pipeline DAG) | no | latest record per station |
| [gold.arrival_cube](#goldarrival_cube) | gold | data-engineering | daily (marley_pipeline DAG, Spark SQL GROUP BY CUBE, pipelines/transform/sql/arrival_cube.sql) | no | rebuilt daily |
| [gold.eta_features](#goldeta_features) | gold | ml | on each training run (marley_pipeline DAG, ml -> python -m ml.train; full rebuild, old versions in Delta time travel) | no | rebuilt per training run; the Delta version used is logged in MLflow (eta_features_delta_version) |
| [gold.eta_reconciliation](#goldeta_reconciliation) | gold | ml | daily (marley_pipeline DAG, gold.gold_and_publish; last 14 days of predictions, full rebuild) | no | rebuilt daily over the last 14 days; Delta history for audit |
| [gold.port_arrivals](#goldport_arrivals) | gold | data-engineering | daily (marley_pipeline DAG, full rebuild; old versions in Delta time travel) | no | rebuilt daily; Delta history for audit |
| [gold.port_arrivals_daily](#goldport_arrivals_daily) | gold | data-engineering | daily (marley_pipeline DAG, full rebuild) | no | rebuilt daily |
| [serving.ais_positions](#servingais_positions) | serving | data-engineering | streaming (Kafka Connect JDBC sink from topic ais.positions, at most one position per vessel per POSITION_MIN_INTERVAL_S) | yes | 3 days (API housekeeping, services/api/app/housekeeping.py) |
| [serving.dq_results](#servingdq_results) | serving | data-engineering | every Spark job (quality gates) | no | 365 days |
| [serving.dq_runs](#servingdq_runs) | serving | data-engineering | every Spark job (quality gates) | no | 365 days |
| [serving.eta_predictions](#servingeta_predictions) | serving | ml | streaming (stream-processor -> topic eta.predictions -> Kafka Connect upsert on mmsi) | no | one row per vessel (overwritten) |
| [serving.eta_predictions_history](#servingeta_predictions_history) | serving | ml | streaming (Kafka Connect insert from topic eta.predictions) | no | 14 days (pruned hourly by the API, services/api/app/housekeeping.py; drift uses the last 7 days) |
| [serving.model_metrics](#servingmodel_metrics) | serving | ml | daily (marley_pipeline DAG, ml) | no | 365 days |
| [serving.vessel_latest](#servingvessel_latest) | serving | data-engineering | streaming (Kafka Connect JDBC sink, upsert on mmsi) | yes | one row per vessel (overwritten) |
| [serving.vessel_static](#servingvessel_static) | serving | data-engineering | streaming (Kafka Connect JDBC sink from compacted topic ais.static, upsert on mmsi) | yes | one row per vessel (overwritten) |
| [serving.weather_latest](#servingweather_latest) | serving | data-engineering | daily (gold job) | no | latest observation per station and element |
| [ref.anchorages](#refanchorages) | ref | data-engineering | when ref.ports is empty or on demand (marley_pipeline DAG, reference; full snapshot, history in Delta time travel) | no | current snapshot |
| [ref.fairways](#reffairways) | ref | data-engineering | when ref.ports is empty or on demand (marley_pipeline DAG, reference; full snapshot, history in Delta time travel) | no | current snapshot |
| [ref.port_facilities](#refport_facilities) | ref | data-engineering | when ref.ports is empty or on demand (marley_pipeline DAG, reference; full snapshot, history in Delta time travel) | no | current snapshot |
| [ref.ports](#refports) | ref | data-engineering | when ref.ports is empty or on demand (marley_pipeline DAG, reference; full snapshot, history in Delta time travel) | no | current snapshot |

## Lineage

```mermaid
flowchart LR
  subgraph bronze
    bronze_ais_raw[bronze.ais_raw]
    bronze_frost_observations[bronze.frost_observations]
    bronze_frost_sources[bronze.frost_sources]
    bronze_hais[bronze.hais]
  end
  subgraph silver
    silver_ais_eta_reports[silver.ais_eta_reports]
    silver_ais_positions[silver.ais_positions]
    silver_vessel_static[silver.vessel_static]
    silver_voyages[silver.voyages]
    silver_weather_observations[silver.weather_observations]
    silver_weather_stations[silver.weather_stations]
  end
  subgraph gold
    gold_arrival_cube[gold.arrival_cube]
    gold_eta_features[gold.eta_features]
    gold_eta_reconciliation[gold.eta_reconciliation]
    gold_port_arrivals[gold.port_arrivals]
    gold_port_arrivals_daily[gold.port_arrivals_daily]
  end
  subgraph serving
    serving_arrival_cube[serving.arrival_cube]
    serving_eta_predictions_history[serving.eta_predictions_history]
    serving_eta_reconciliation[serving.eta_reconciliation]
    serving_model_metrics[serving.model_metrics]
    serving_port_arrivals[serving.port_arrivals]
    serving_port_arrivals_daily[serving.port_arrivals_daily]
    serving_weather_latest[serving.weather_latest]
  end
  subgraph ref
    ref_anchorages[ref.anchorages]
    ref_fairways[ref.fairways]
    ref_port_facilities[ref.port_facilities]
    ref_ports[ref.ports]
  end
  bronze_ais_raw --> silver_ais_eta_reports
  bronze_ais_raw --> silver_ais_positions
  bronze_ais_raw --> silver_vessel_static
  bronze_frost_observations --> silver_weather_observations
  bronze_frost_sources --> silver_weather_stations
  bronze_hais --> silver_ais_eta_reports
  bronze_hais --> silver_ais_positions
  bronze_hais --> silver_vessel_static
  gold_arrival_cube --> serving_arrival_cube
  gold_eta_reconciliation --> serving_eta_reconciliation
  gold_eta_reconciliation --> serving_model_metrics
  gold_port_arrivals --> gold_arrival_cube
  gold_port_arrivals --> gold_eta_reconciliation
  gold_port_arrivals --> gold_port_arrivals_daily
  gold_port_arrivals --> serving_port_arrivals
  gold_port_arrivals_daily --> serving_port_arrivals_daily
  ref_anchorages --> silver_voyages
  ref_fairways --> silver_voyages
  ref_port_facilities --> silver_voyages
  ref_ports --> gold_eta_features
  ref_ports --> gold_port_arrivals
  ref_ports --> silver_vessel_static
  ref_ports --> silver_voyages
  serving_eta_predictions_history --> gold_eta_reconciliation
  serving_eta_reconciliation --> serving_model_metrics
  silver_ais_eta_reports --> gold_eta_features
  silver_ais_positions --> gold_eta_features
  silver_ais_positions --> silver_voyages
  silver_vessel_static --> gold_eta_features
  silver_vessel_static --> gold_eta_reconciliation
  silver_vessel_static --> gold_port_arrivals
  silver_voyages --> gold_eta_features
  silver_voyages --> gold_port_arrivals
  silver_weather_observations --> gold_eta_features
  silver_weather_observations --> gold_port_arrivals
  silver_weather_observations --> serving_weather_latest
  silver_weather_stations --> gold_eta_features
  silver_weather_stations --> gold_port_arrivals
  silver_weather_stations --> silver_weather_observations
```

## bronze.ais_raw

- **Owner:** data-engineering
- **Source:** Open Waters live AIS (Kystverket via BarentsWatch, community stations, aisstream.io)
- **Location:** s3a://lakehouse/bronze/ais_raw
- **Refresh:** daily (marley_pipeline DAG, bronze, reads Kafka topic ais.raw from the last stored offset)
- **Licence:** NLOD 2.0 (Kystverket); other Open Waters feeds per row `license` (e.g. CC0)
- **Personal data:** Indirect: the MMSI of a leisure craft can identify a private owner. No crew data is collected.
- **Retention:** 365 days (purged weekly by transform.maintenance)
- **Partitioned by:** ingest_date
- **Upstream:** kafka:ais.raw
- **Downstream:** silver.ais_positions, silver.vessel_static
- **Quality gates:** columns exist; raw, kafka_partition, kafka_offset not null; observed_at not null (99 %); raw looks like an AIS sentence (95 %); (kafka_partition, kafka_offset) unique

| Column | Type | Nullable | Description |
|---|---|---|---|
| `raw` | string | no | NMEA sentence with its tag block, as received |
| `source` | string | yes | Open Waters feed (e.g. barentswatch) |
| `station` | string | yes | Receiving station |
| `license` | string | yes | Licence of the message, kept for attribution |
| `observed_at` | timestamp | yes | Receiver timestamp (tag block c:) |
| `received_at` | timestamp | yes | Producer wall clock |
| `kafka_partition` | int | no | Source partition |
| `kafka_offset` | bigint | no | Source offset (unique with the partition: each message lands once) |
| `kafka_timestamp` | timestamp | yes | Kafka record timestamp |
| `_ingested_at` | timestamp | yes | Load time |
| `ingest_date` | string | yes | Partition, yyyy-MM-dd of the Kafka timestamp |

## bronze.frost_observations

- **Owner:** data-engineering
- **Source:** MET Norway Frost API
- **Location:** s3a://lakehouse/bronze/frost_observations
- **Refresh:** daily (marley_pipeline DAG, bronze)
- **Licence:** NLOD 2.0 and CC BY 4.0 (MET Norway)
- **Personal data:** no
- **Retention:** 365 days (purged weekly by transform.maintenance)
- **Partitioned by:** window_date
- **Upstream:** https://frost.met.no/observations/v0.jsonld
- **Downstream:** silver.weather_observations
- **Quality gates:** columns exist; request_id, window_date not null; http_status in (200, 404); response_json not null

| Column | Type | Nullable | Description |
|---|---|---|---|
| `request_id` | string | no | Hash of endpoint + parameters |
| `endpoint` | string | no | Frost endpoint |
| `params` | string | no | Request parameters, JSON |
| `http_status` | int | no | 200, or 404 when Frost has no data |
| `response_json` | string | yes | Raw response body |
| `fetched_at` | timestamp | no | Request time |
| `window_date` | string | no | Partition, day requested |

## bronze.frost_sources

- **Owner:** data-engineering
- **Source:** MET Norway Frost API
- **Location:** s3a://lakehouse/bronze/frost_sources
- **Refresh:** daily (marley_pipeline DAG, bronze)
- **Licence:** NLOD 2.0 and CC BY 4.0 (MET Norway)
- **Personal data:** no
- **Retention:** 365 days (purged weekly by transform.maintenance)
- **Partitioned by:** window_date
- **Upstream:** https://frost.met.no/sources/v0.jsonld
- **Downstream:** silver.weather_stations

Schema: Same columns as bronze.frost_observations (raw Frost station metadata responses)

## bronze.hais

One row per line of a HAIS export file, as received (CSV row, CSV header or NMEA sentence)

- **Owner:** data-engineering
- **Source:** Kystverket historical AIS (HAIS), or the synthetic generator (pipelines/tools/generate_hais.py)
- **Location:** s3a://lakehouse/bronze/hais
- **Refresh:** daily (marley_pipeline DAG, bronze.hais_topic_to_bronze; reads Kafka topic hais.raw from the last stored offset)
- **Licence:** NLOD 2.0 (Kystverket)
- **Personal data:** Indirect: the MMSI of a leisure craft can identify a private owner. No crew data is collected.
- **Retention:** 365 days (purged weekly by transform.maintenance)
- **Partitioned by:** ingest_date
- **Upstream:** file:data/landing/hais, kafka:hais.raw (Kafka Connect SpoolDir source, infra/kafka/connectors/hais-files-source.json)
- **Downstream:** silver.ais_positions, silver.vessel_static
- **Quality gates:** mapped columns exist after the CSV split (config/hais.yaml); _source_file not null

| Column | Type | Nullable | Description |
|---|---|---|---|
| `raw` | string | yes | The line as received; Silver splits CSV lines on the file's header (HAIS_FORMAT, HAIS_CSV_*) |
| `_source_file` | string | no | Landing file name (Kafka header file.name) |
| `_line` | long | yes | Line number in the file (Kafka header file.offset); the lowest is the CSV header |
| `kafka_partition` | int | no | Partition in hais.raw |
| `kafka_offset` | long | no | Offset in hais.raw (each message lands once) |
| `kafka_timestamp` | timestamp | yes | Time Kafka Connect produced the line |
| `_ingested_at` | timestamp | yes | Load time into Bronze |
| `ingest_date` | string | yes | Partition, date of kafka_timestamp |

## silver.ais_eta_reports

- **Owner:** data-engineering
- **Source:** derived
- **Location:** s3a://lakehouse/silver/ais_eta_reports
- **Refresh:** daily (marley_pipeline DAG, silver_ais job, merge)
- **Licence:** NLOD 2.0 (Kystverket); other Open Waters feeds per Bronze row `license` (e.g. CC0)
- **Personal data:** Indirect: the MMSI of a leisure craft can identify a private owner. No crew data is collected.
- **Retention:** 365 days (purged weekly by transform.maintenance); Delta history for audit
- **Upstream:** bronze.ais_raw, bronze.hais
- **Downstream:** gold.eta_features (AIS ETA baseline)
- **Quality gates:** none of its own; built from the batch that passed the silver.vessel_static gate

| Column | Type | Nullable | Description |
|---|---|---|---|
| `mmsi` | bigint | no | Vessel MMSI |
| `reported_at` | timestamp | no | First message (type 5) carrying this destination and ETA |
| `destination` | string | yes | Crew-typed destination |
| `ais_eta` | timestamp | no | Crew-reported ETA (year inferred) |

## silver.ais_positions

- **Owner:** data-engineering
- **Source:** derived
- **Location:** s3a://lakehouse/silver/ais_positions
- **Refresh:** daily (marley_pipeline DAG, incremental merge)
- **Licence:** NLOD 2.0 (Kystverket); other Open Waters feeds per row `license` (e.g. CC0)
- **Personal data:** Indirect: the MMSI of a leisure craft can identify a private owner. No crew data is collected.
- **Retention:** 365 days (purged weekly by transform.maintenance)
- **Partitioned by:** ts_date
- **Upstream:** bronze.ais_raw, bronze.hais
- **Downstream:** silver.voyages, gold.eta_features
- **Quality gates:** mmsi, ts, lat, lon, slot, ts_date, source not null; mmsi, lat, lon, sog, cog in range; source in (live, hais); (mmsi, slot) unique; rejected rows -> quarantine/silver_ais_positions_rejected with reject_reason

| Column | Type | Nullable | Description |
|---|---|---|---|
| `mmsi` | bigint | no | Vessel MMSI (200000000-799999999) |
| `ts` | timestamp | no | Receiver time, UTC |
| `lat` | double | no | Latitude, WGS 84 |
| `lon` | double | no | Longitude, WGS 84 |
| `sog` | double | yes | Speed over ground, knots (<= 60) |
| `cog` | double | yes | Course over ground, degrees [0, 360) |
| `heading` | int | yes | True heading |
| `nav_status` | int | yes | AIS navigational status |
| `msg_type` | int | yes | AIS message type |
| `source` | string | no | live \| hais |
| `feed` | string | yes | Open Waters feed or kystverket-hais |
| `license` | string | yes | Licence of the message |
| `slot` | bigint | no | 30 s slot; one position per vessel and slot |
| `ts_date` | string | no | Partition, yyyy-MM-dd |
| `_loaded_at` | timestamp | yes | Load time |

## silver.vessel_static

- **Owner:** data-engineering
- **Source:** derived
- **Location:** s3a://lakehouse/silver/vessel_static
- **Refresh:** daily (marley_pipeline DAG, merge)
- **Licence:** NLOD 2.0 (Kystverket); other Open Waters feeds per row `license` (e.g. CC0)
- **Personal data:** Indirect: the MMSI of a leisure craft can identify a private owner. No crew data is collected.
- **Retention:** latest record per vessel
- **Upstream:** bronze.ais_raw, bronze.hais, ref.ports
- **Downstream:** gold.port_arrivals, gold.eta_features
- **Quality gates:** mmsi, updated_at, vessel_type not null; mmsi unique; vessel_type in the known set; length 1-500 m, draught 0-30 m (warning)

| Column | Type | Nullable | Description |
|---|---|---|---|
| `mmsi` | bigint | no | Vessel MMSI (unique) |
| `imo` | bigint | yes | IMO number |
| `call_sign` | string | yes | Radio call sign |
| `name` | string | yes | Vessel name |
| `ship_type` | int | yes | AIS ship type code |
| `vessel_type` | string | no | Group: cargo \| tanker \| passenger \| fishing \| ... (rules.vessel_type) |
| `length` | double | yes | Metres |
| `beam` | double | yes | Metres |
| `draught` | double | yes | Metres |
| `destination` | string | yes | Crew-typed destination |
| `destination_port_id` | string | yes | Destination matched to a UN/LOCODE through ref.ports aliases |
| `ais_eta` | timestamp | yes | Crew-reported ETA |
| `updated_at` | timestamp | no | Last change |
| `source` | string | yes | live \| hais |

## silver.voyages

- **Owner:** data-engineering
- **Source:** derived
- **Location:** s3a://lakehouse/silver/voyages
- **Refresh:** daily (marley_pipeline DAG; rebuilt from the earliest changed day, --full rebuilds all)
- **Licence:** NLOD 2.0 (Kystverket); other Open Waters feeds per row `license` (e.g. CC0)
- **Personal data:** Indirect: the MMSI of a leisure craft can identify a private owner. No crew data is collected.
- **Retention:** 365 days (purged weekly by transform.maintenance)
- **Upstream:** silver.ais_positions, ref.ports
- **Downstream:** gold.port_arrivals, gold.eta_features (training labels)
- **Quality gates:** voyage_id, mmsi, port_id, arrived_at, arrived_date not null; voyage_id unique; duration_min 0-14 days; dwell_min >= 0; distance_nm 0-3000; arrived_at > departed_at

| Column | Type | Nullable | Description |
|---|---|---|---|
| `voyage_id` | string | no | Hash of mmsi and arrival time (unique) |
| `mmsi` | bigint | no | Vessel MMSI |
| `port_id` | string | no | Arrival port, UN/LOCODE |
| `arrived_at` | timestamp | no | First stopped position in the port |
| `entered_port_at` | timestamp | yes | Entry into the port area |
| `left_at` | timestamp | yes | Last stopped position before leaving |
| `dwell_min` | double | yes | Minutes stopped in port |
| `origin_port_id` | string | yes | Previous port in the same unbroken track |
| `departed_at` | timestamp | yes | Departure from the origin port |
| `duration_min` | double | yes | departed_at -> arrived_at, minutes |
| `distance_nm` | double | yes | Sailed track length |
| `n_positions` | int | yes | Positions between departure and arrival |
| `source` | string | yes | live \| hais |
| `arrived_date` | string | no | yyyy-MM-dd |

## silver.weather_observations

- **Owner:** data-engineering
- **Source:** derived
- **Location:** s3a://lakehouse/silver/weather_observations
- **Refresh:** daily (marley_pipeline DAG, merge)
- **Licence:** NLOD 2.0 and CC BY 4.0 (MET Norway)
- **Personal data:** no
- **Retention:** 365 days (purged weekly by transform.maintenance)
- **Partitioned by:** obs_date
- **Upstream:** bronze.frost_observations, silver.weather_stations
- **Downstream:** gold.port_arrivals, serving.weather_latest, gold.eta_features
- **Quality gates:** station_id, element, observed_at, obs_date not null; (station_id, element, observed_at) unique; value, lat not null (99 %, warning)

| Column | Type | Nullable | Description |
|---|---|---|---|
| `station_id` | string | no | Frost station (SNxxxxx) |
| `element` | string | no | Frost element id, e.g. wind_speed |
| `observed_at` | timestamp | no | Observation time |
| `value` | double | yes | Observed value |
| `unit` | string | yes | Unit |
| `time_resolution` | string | yes | ISO 8601 duration, e.g. PT1H |
| `lat` | double | yes | Station latitude |
| `lon` | double | yes | Station longitude |
| `obs_date` | string | no | Partition |

## silver.weather_stations

- **Owner:** data-engineering
- **Source:** derived
- **Location:** s3a://lakehouse/silver/weather_stations
- **Refresh:** daily (marley_pipeline DAG)
- **Licence:** NLOD 2.0 and CC BY 4.0 (MET Norway)
- **Personal data:** no
- **Retention:** latest record per station
- **Upstream:** bronze.frost_sources
- **Downstream:** silver.weather_observations, gold.port_arrivals

| Column | Type | Nullable | Description |
|---|---|---|---|
| `station_id` | string | no | Frost station |
| `name` | string | yes | Station name |
| `lat` | double | yes | Latitude |
| `lon` | double | yes | Longitude |
| `masl` | double | yes | Metres above sea level |

## gold.arrival_cube

- **Owner:** data-engineering
- **Source:** derived
- **Location:** s3a://lakehouse/gold/arrival_cube
- **Published to:** serving.arrival_cube
- **Refresh:** daily (marley_pipeline DAG, Spark SQL GROUP BY CUBE, pipelines/transform/sql/arrival_cube.sql)
- **Licence:** NLOD 2.0 (Kystverket); other Open Waters feeds per row `license` (e.g. CC0)
- **Personal data:** no
- **Retention:** rebuilt daily
- **Upstream:** gold.port_arrivals
- **Downstream:** serving.arrival_cube, Superset
- **Quality gates:** dimensions and arrivals not null; arrivals >= 1; dimension combination unique

| Column | Type | Nullable | Description |
|---|---|---|---|
| `port_id` | text | no | UN/LOCODE or ALL |
| `port_name` | text | yes | Port name or 'All ports' |
| `vessel_type` | text | no | Vessel group or ALL |
| `arrival_month` | text | no | yyyy-MM or ALL |
| `weather_condition` | text | no | Weather class or ALL |
| `grouping_level` | integer | no | Spark GROUPING_ID: 0 finest cells .. 15 grand total |
| `arrivals` | bigint | no | Arrivals |
| `vessels` | bigint | no | Distinct vessels |
| `avg_voyage_min` | double precision | yes | Average voyage minutes |
| `median_voyage_min` | double precision | yes | Approximate median voyage minutes |
| `avg_dwell_min` | double precision | yes | Average minutes in port |
| `avg_distance_nm` | double precision | yes | Average sailed distance |
| `avg_wind_speed` | double precision | yes | Average wind, m/s |

## gold.eta_features

- **Owner:** ml
- **Source:** derived
- **Location:** s3a://lakehouse/gold/eta_features
- **Refresh:** on each training run (marley_pipeline DAG, ml -> python -m ml.train; full rebuild, old versions in Delta time travel)
- **Licence:** NLOD 2.0 (Kystverket); other Open Waters feeds per row `license` (e.g. CC0); weather NLOD 2.0 and CC BY 4.0 (MET Norway)
- **Personal data:** Leisure craft (ship types 36, 37) excluded unless GOLD_EXCLUDE_LEISURE=false.
- **Retention:** rebuilt per training run; the Delta version used is logged in MLflow (eta_features_delta_version)
- **Upstream:** silver.voyages, silver.ais_positions, silver.vessel_static, silver.weather_observations, silver.weather_stations, silver.ais_eta_reports, ref.ports
- **Downstream:** MLflow model marley-eta, stream-processor (same features live, ml/features.py)
- **Quality gates:** keys and label not null; (voyage_id, ts) unique; minutes_remaining 0-72 h; remaining_nm 0-3000; sog 0-60 kn; course_dev 0-180; hour 0-23; weather_condition in its set; coverage (warning): wind >= 50 %, AIS ETA >= 20 %

| Column | Type | Nullable | Description |
|---|---|---|---|
| `voyage_id` | string | no | From silver.voyages |
| `mmsi` | bigint | no | Vessel MMSI |
| `port_id` | string | no | Destination (actual arrival port), UN/LOCODE |
| `ts` | timestamp | no | Position time (one row per vessel per 5 min) |
| `arrived_at` | timestamp | no | Actual arrival; drives the time-based train/test split |
| `minutes_remaining` | double | no | Label: arrived_at - ts in minutes (0-4320) |
| `remaining_nm` | double | yes | Great-circle distance to the port centre, nm |
| `dist_speed_min` | double | yes | remaining_nm / sog x 60 (baseline 1, also a feature) |
| `sog` | double | yes | Speed over ground, knots |
| `avg_sog_1h` | double | yes | Mean SOG over the last hour of the voyage |
| `closing_speed_1h` | double | yes | Knots closed on the port over the last hour (null under 10 min of track) |
| `course_dev` | double | yes | \|COG - bearing to port\|, 0-180 degrees |
| `fairway_nm` | double | yes | Distance to the nearest Kystinfo fairway, nm (capped at 10) |
| `port_anchorages` | double | yes | Kystinfo anchorage areas within 10 nm of the destination port |
| `vessel_type` | double | yes | Code of the vessel group (ml/features.py VESSEL_TYPES) |
| `length` | double | yes | Metres |
| `draught` | double | yes | Metres |
| `wind_speed` | double | yes | m/s, nearest Frost station within 30 nm, same hour |
| `wind_from_direction` | double | yes | Degrees, same station and hour |
| `wind_gust` | double | yes | Max gust PT1H, m/s |
| `wave_height` | double | yes | Significant wave height, m (when the station reports it) |
| `visibility` | double | yes | Horizontal visibility, m (when reported) |
| `vessels_to_port` | double | yes | Other voyages in progress to the same port that hour |
| `port_arrivals_7d` | double | yes | Arrivals at the port in the 7 days before |
| `hour` | double | yes | Hour of day, UTC |
| `day_of_week` | double | yes | 0 = Monday |
| `month` | double | yes | 1-12 |
| `ais_eta_min` | double | yes | Baseline 2: latest crew AIS ETA since departure - ts, minutes |
| `weather_condition` | string | no | calm \| moderate \| strong \| gale \| unknown (evaluation breakdown) |

## gold.eta_reconciliation

Lambda reconciliation, one row per live ETA prediction (speed layer) with the actual arrival the batch layer detected

- **Owner:** ml
- **Source:** derived
- **Location:** s3a://lakehouse/gold/eta_reconciliation
- **Published to:** serving.eta_reconciliation
- **Refresh:** daily (marley_pipeline DAG, gold.gold_and_publish; last 14 days of predictions, full rebuild)
- **Licence:** NLOD 2.0 (Kystverket)
- **Personal data:** Leisure craft (ship types 36, 37) excluded unless GOLD_EXCLUDE_LEISURE=false.
- **Retention:** rebuilt daily over the last 14 days; Delta history for audit
- **Upstream:** serving.eta_predictions_history, gold.port_arrivals, silver.vessel_static
- **Downstream:** serving.eta_reconciliation, serving.model_metrics (drift, FR-10), marley_pipeline retraining decision
- **Quality gates:** mmsi, predicted_at, predicted_min, status not null; one row per (mmsi, predicted_at); status in arrived, pending, no_arrival; actual_min between 0 and 72 h

| Column | Type | Nullable | Description |
|---|---|---|---|
| `mmsi` | bigint | no | Vessel |
| `predicted_at` | timestamptz | no | Time of the live prediction |
| `port_id` | text | yes | Predicted destination (UN/LOCODE) |
| `vessel_type` | text | yes | Vessel group |
| `model_version` | text | yes | Model version that scored it |
| `predicted_min` | double precision | no | Speed layer, minutes remaining |
| `arrived_at` | timestamptz | yes | Batch layer, first actual arrival at that port within 72 h |
| `voyage_id` | text | yes | Voyage of that arrival (silver.voyages) |
| `actual_min` | double precision | yes | arrived_at - predicted_at, minutes |
| `error_min` | double precision | yes | predicted_min - actual_min |
| `status` | text | no | arrived \| pending \| no_arrival |

## gold.port_arrivals

- **Owner:** data-engineering
- **Source:** derived
- **Location:** s3a://lakehouse/gold/port_arrivals
- **Published to:** serving.port_arrivals
- **Refresh:** daily (marley_pipeline DAG, full rebuild; old versions in Delta time travel)
- **Licence:** NLOD 2.0 (Kystverket); other Open Waters feeds per row `license` (e.g. CC0); weather NLOD 2.0 and CC BY 4.0 (MET Norway)
- **Personal data:** Leisure craft (ship types 36, 37) excluded unless GOLD_EXCLUDE_LEISURE=false.
- **Retention:** rebuilt daily; Delta history for audit
- **Upstream:** silver.voyages, silver.vessel_static, silver.weather_observations, silver.weather_stations, ref.ports
- **Downstream:** gold.port_arrivals_daily, gold.arrival_cube, serving.port_arrivals, Superset, agent: arrivals for a port
- **Quality gates:** keys not null; voyage_id unique; vessel_type and weather_condition in their sets; duration_min 0-14 days; wind_speed 0-75 m/s; arrival_hour 0-23; join coverage (warning): vessel type known >= 50 %, wind >= 50 %, port name

| Column | Type | Nullable | Description |
|---|---|---|---|
| `voyage_id` | string | no | From silver.voyages (unique) |
| `port_id` | string | no | Arrival port, UN/LOCODE |
| `port_name` | string | yes | Port name |
| `mmsi` | bigint | no | Vessel MMSI |
| `arrived_at` | timestamp | no | Arrival time |
| `origin_port_id` | string | yes | Origin port |
| `departed_at` | timestamp | yes | Departure time |
| `duration_min` | double | yes | Voyage minutes |
| `distance_nm` | double | yes | Sailed distance |
| `dwell_min` | double | yes | Minutes stopped in port |
| `n_positions` | int | yes | Positions in the voyage |
| `ship_type` | int | yes | AIS ship type |
| `vessel_type` | string | no | Vessel group |
| `length` | double | yes | Metres |
| `draught` | double | yes | Metres |
| `station_id` | string | yes | Nearest Frost station (within 30 nm) |
| `wind_speed` | double | yes | m/s at arrival (observation within 90 min) |
| `weather_condition` | string | no | calm \| moderate \| strong \| gale \| unknown (Beaufort classes) |
| `source` | string | yes | live \| hais |
| `arrival_date` | date | no | Arrival day |
| `arrival_month` | string | yes | yyyy-MM |
| `arrival_hour` | int | yes | 0-23 |
| `day_of_week` | string | yes | Mon..Sun |
| `season` | string | yes | winter \| spring \| summer \| autumn |

## gold.port_arrivals_daily

- **Owner:** data-engineering
- **Source:** derived
- **Location:** s3a://lakehouse/gold/port_arrivals_daily
- **Published to:** serving.port_arrivals_daily
- **Refresh:** daily (marley_pipeline DAG, full rebuild)
- **Licence:** NLOD 2.0 (Kystverket); other Open Waters feeds per row `license` (e.g. CC0)
- **Personal data:** no
- **Retention:** rebuilt daily
- **Upstream:** gold.port_arrivals
- **Downstream:** serving.port_arrivals_daily, Superset

| Column | Type | Nullable | Description |
|---|---|---|---|
| `port_id` | text | no | UN/LOCODE |
| `port_name` | text | yes | Port name |
| `arrival_date` | date | no | Day |
| `vessel_type` | text | no | Vessel group |
| `arrivals` | bigint | no | Arrivals |
| `vessels` | bigint | no | Distinct vessels |
| `avg_voyage_min` | double precision | yes | Average voyage minutes |
| `avg_dwell_min` | double precision | yes | Average minutes in port |
| `avg_wind_speed` | double precision | yes | Average wind at arrival, m/s |

## serving.ais_positions

- **Owner:** data-engineering
- **Source:** Open Waters live AIS (Kystverket via BarentsWatch, community stations, aisstream.io)
- **Location:** postgresql://postgres/marley serving.ais_positions
- **Refresh:** streaming (Kafka Connect JDBC sink from topic ais.positions, at most one position per vessel per POSITION_MIN_INTERVAL_S)
- **Licence:** NLOD 2.0 (Kystverket); other Open Waters feeds per row `license` (e.g. CC0)
- **Personal data:** Indirect: the MMSI of a leisure craft can identify a private owner. No crew data is collected.
- **Retention:** 3 days (API housekeeping, services/api/app/housekeeping.py)
- **Upstream:** kafka:ais.positions
- **Downstream:** API GET /vessels/{mmsi}/track, web map tracks
- **Quality gates:** producer: valid MMSI and position

| Column | Type | Nullable | Description |
|---|---|---|---|
| `mmsi` | bigint | no | Maritime Mobile Service Identity (vessel radio id) |
| `ts` | timestamptz | no | Receiver timestamp of the position (AIS tag block c:), UTC |
| `lat` | double precision | no | Latitude, WGS 84 |
| `lon` | double precision | no | Longitude, WGS 84 |
| `sog` | double precision | yes | Speed over ground, knots |
| `cog` | double precision | yes | Course over ground, degrees |
| `heading` | integer | yes | True heading, degrees (511 = not available) |
| `nav_status` | integer | yes | AIS navigational status (0 under way, 1 anchored, 5 moored, ...) |
| `msg_type` | integer | no | AIS message type (1, 2, 3, 18, 19) |
| `received_at` | timestamptz | no | Producer wall clock when the message was received |

## serving.dq_results

- **Owner:** data-engineering
- **Source:** derived
- **Location:** postgresql://postgres/marley serving.dq_results
- **Refresh:** every Spark job (quality gates)
- **Licence:** internal
- **Personal data:** no
- **Retention:** 365 days
- **Upstream:** pipelines/quality gates
- **Downstream:** Grafana data quality panels

| Column | Type | Nullable | Description |
|---|---|---|---|
| `run_id` | text | no | Gate run id |
| `checked_at` | timestamptz | no |  |
| `layer` | text | no |  |
| `table_name` | text | no |  |
| `expectation` | text | no | Great Expectations expectation type |
| `column_name` | text | yes |  |
| `severity` | text | no | critical (blocks the batch) \| warning |
| `success` | boolean | no | Expectation met |
| `element_count` | bigint | yes |  |
| `unexpected_count` | bigint | yes |  |
| `unexpected_percent` | double precision | yes | Share of rows failing |
| `details` | jsonb | yes | Expectation result, JSON |

## serving.dq_runs

- **Owner:** data-engineering
- **Source:** derived
- **Location:** postgresql://postgres/marley serving.dq_runs
- **Refresh:** every Spark job (quality gates)
- **Licence:** internal
- **Personal data:** no
- **Retention:** 365 days
- **Upstream:** pipelines/quality gates
- **Downstream:** Grafana data quality panels

| Column | Type | Nullable | Description |
|---|---|---|---|
| `run_id` | text | no | Gate run id |
| `checked_at` | timestamptz | no | Check time |
| `layer` | text | no | bronze \| silver \| gold |
| `table_name` | text | no | Checked table |
| `row_count` | bigint | no | Rows checked |
| `expectations` | integer | no | Expectations evaluated |
| `failed_critical` | integer | no | Failed blocking expectations |
| `failed_warning` | integer | no | Failed warnings |
| `success` | boolean | no | Batch passed (no critical failure) |
| `quarantine_path` | text | yes | Where a failed batch was written |

## serving.eta_predictions

- **Owner:** ml
- **Source:** derived
- **Location:** postgresql://postgres/marley serving.eta_predictions
- **Refresh:** streaming (stream-processor -> topic eta.predictions -> Kafka Connect upsert on mmsi)
- **Licence:** MARLEY model output
- **Personal data:** no
- **Retention:** one row per vessel (overwritten)
- **Upstream:** kafka:eta.predictions, mlflow:registered ETA model
- **Downstream:** API GET /vessels/{mmsi}/eta, /ports/{port}/arrivals, web map, agent

| Column | Type | Nullable | Description |
|---|---|---|---|
| `mmsi` | bigint | no | Vessel MMSI |
| `predicted_at` | timestamptz | no | When the prediction was computed |
| `destination_port_id` | text | yes | UN/LOCODE of the destination port |
| `eta_predicted` | timestamptz | yes | Predicted arrival time |
| `minutes_remaining` | double precision | yes | Predicted minutes to arrival (model target) |
| `ais_eta` | timestamptz | yes | Crew-reported ETA at prediction time |
| `model_name` | text | yes | MLflow registered model name |
| `model_version` | text | yes | MLflow model version |
| `factors` | jsonb | yes | Main drivers of the prediction (FR-11), JSON |

## serving.eta_predictions_history

- **Owner:** ml
- **Source:** derived
- **Location:** postgresql://postgres/marley serving.eta_predictions_history
- **Refresh:** streaming (Kafka Connect insert from topic eta.predictions)
- **Licence:** MARLEY model output
- **Personal data:** no
- **Retention:** 14 days (pruned hourly by the API, services/api/app/housekeeping.py; drift uses the last 7 days)
- **Upstream:** kafka:eta.predictions
- **Downstream:** gold.eta_reconciliation (Lambda reconciliation with actual arrivals), Grafana

| Column | Type | Nullable | Description |
|---|---|---|---|
| `mmsi` | bigint | no | Vessel MMSI |
| `predicted_at` | timestamptz | no | When the prediction was computed |
| `destination_port_id` | text | yes | UN/LOCODE of the destination port |
| `eta_predicted` | timestamptz | yes | Predicted arrival time |
| `minutes_remaining` | double precision | yes | Predicted minutes to arrival (model target) |
| `ais_eta` | timestamptz | yes | Crew-reported ETA at prediction time |
| `model_name` | text | yes | MLflow registered model name |
| `model_version` | text | yes | MLflow model version |
| `factors` | jsonb | yes | Main drivers of the prediction (FR-11), JSON |

## serving.model_metrics

- **Owner:** ml
- **Source:** derived
- **Location:** postgresql://postgres/marley serving.model_metrics
- **Refresh:** daily (marley_pipeline DAG, ml)
- **Licence:** internal
- **Personal data:** no
- **Retention:** 365 days
- **Upstream:** serving.eta_reconciliation, mlflow
- **Downstream:** Grafana model accuracy and drift panels, marley_pipeline retraining decision

| Column | Type | Nullable | Description |
|---|---|---|---|
| `computed_at` | timestamptz | no | Check time |
| `model_name` | text | no | Registered model |
| `model_version` | text | yes | Version checked |
| `window_days` | integer | no | Rolling window |
| `predictions` | bigint | no | Predictions matched to an actual arrival |
| `mae_min` | double precision | yes | Rolling MAE, minutes |
| `rmse_min` | double precision | yes | Rolling RMSE, minutes |
| `reference_mae_min` | double precision | yes | Test-set MAE of the registered model |
| `drift` | boolean | no | Rolling MAE above reference x (1 + ETA_DRIFT_TOLERANCE) |
| `retrain_triggered` | boolean | no | Retraining started by this check |

## serving.vessel_latest

- **Owner:** data-engineering
- **Source:** Open Waters live AIS (Kystverket via BarentsWatch, community stations, aisstream.io)
- **Location:** postgresql://postgres/marley serving.vessel_latest
- **Refresh:** streaming (Kafka Connect JDBC sink, upsert on mmsi)
- **Licence:** NLOD 2.0 (Kystverket); other Open Waters feeds per row `license` (e.g. CC0)
- **Personal data:** Indirect: the MMSI of a leisure craft can identify a private owner. No crew data is collected.
- **Retention:** one row per vessel (overwritten)
- **Upstream:** kafka:ais.positions
- **Downstream:** API GET /vessels, /ws/live, web live map, agent: vessel status, Grafana

| Column | Type | Nullable | Description |
|---|---|---|---|
| `mmsi` | bigint | no | Maritime Mobile Service Identity (vessel radio id) |
| `ts` | timestamptz | no | Receiver timestamp of the position (AIS tag block c:), UTC |
| `lat` | double precision | no | Latitude, WGS 84 |
| `lon` | double precision | no | Longitude, WGS 84 |
| `sog` | double precision | yes | Speed over ground, knots |
| `cog` | double precision | yes | Course over ground, degrees |
| `heading` | integer | yes | True heading, degrees (511 = not available) |
| `nav_status` | integer | yes | AIS navigational status (0 under way, 1 anchored, 5 moored, ...) |
| `msg_type` | integer | no | AIS message type (1, 2, 3, 18, 19) |
| `received_at` | timestamptz | no | Producer wall clock when the message was received |

## serving.vessel_static

- **Owner:** data-engineering
- **Source:** Open Waters live AIS (Kystverket via BarentsWatch, community stations, aisstream.io)
- **Location:** postgresql://postgres/marley serving.vessel_static
- **Refresh:** streaming (Kafka Connect JDBC sink from compacted topic ais.static, upsert on mmsi)
- **Licence:** NLOD 2.0 (Kystverket); other Open Waters feeds per row `license` (e.g. CC0)
- **Personal data:** Indirect: the MMSI of a leisure craft can identify a private owner. No crew data is collected.
- **Retention:** one row per vessel (overwritten)
- **Upstream:** kafka:ais.static
- **Downstream:** API, web map, stream-processor features

| Column | Type | Nullable | Description |
|---|---|---|---|
| `mmsi` | bigint | no | Vessel MMSI |
| `imo` | bigint | yes | IMO number |
| `call_sign` | text | yes | Radio call sign |
| `name` | text | yes | Vessel name |
| `ship_type` | integer | yes | AIS ship type code |
| `length` | double precision | yes | Length in metres (to_bow + to_stern) |
| `beam` | double precision | yes | Beam in metres |
| `draught` | double precision | yes | Draught in metres |
| `destination` | text | yes | Destination typed by the crew (free text) |
| `ais_eta` | timestamptz | yes | Crew-reported ETA (year inferred) |
| `updated_at` | timestamptz | no | When the static record last changed |

## serving.weather_latest

- **Owner:** data-engineering
- **Source:** MET Norway Frost API
- **Location:** postgresql://postgres/marley serving.weather_latest
- **Refresh:** daily (gold job)
- **Licence:** NLOD 2.0 and CC BY 4.0 (MET Norway)
- **Personal data:** no
- **Retention:** latest observation per station and element
- **Upstream:** silver.weather_observations
- **Downstream:** API GET /weather/latest, /vessels/{mmsi}/weather, agent: weather on route

| Column | Type | Nullable | Description |
|---|---|---|---|
| `station_id` | text | no | Frost station |
| `element` | text | no | Frost element id |
| `observed_at` | timestamptz | no | Observation time |
| `value` | double precision | yes | Value |
| `unit` | text | yes | Unit |
| `lat` | double precision | no | Station latitude |
| `lon` | double precision | no | Station longitude |

## ref.anchorages

Anchorage areas: a vessel stopped inside one is waiting, not arrived

- **Owner:** data-engineering
- **Source:** Kystverket Kystinfo (GeoJSON in pipelines/reference/kystinfo)
- **Location:** s3a://lakehouse/bronze/kystinfo_anchorages (plus _source file and _ingested_at) and postgresql://postgres/marley ref.anchorages
- **Refresh:** when ref.ports is empty or on demand (marley_pipeline DAG, reference; full snapshot, history in Delta time travel)
- **Licence:** NLOD 2.0 (Kystverket)
- **Personal data:** no
- **Retention:** current snapshot
- **Upstream:** pipelines/reference/kystinfo
- **Downstream:** silver.voyages

| Column | Type | Nullable | Description |
|---|---|---|---|
| `anchorage_id` | integer | no |  |
| `name` | text | yes |  |
| `municipality` | text | yes |  |
| `max_vessel` | text | yes | free text from Kystverket, e.g. "103 m, ..." |
| `classification` | smallint | yes | 1 heavily used .. 3 strategic |
| `geom` | jsonb | no | GeoJSON Polygon, WGS 84 |
| `min_lat` | double precision | no |  |
| `min_lon` | double precision | no |  |
| `max_lat` | double precision | no |  |
| `max_lon` | double precision | no |  |

## ref.fairways

Main (Hovedled) and secondary (Biled) fairways

- **Owner:** data-engineering
- **Source:** Kystverket Kystinfo (GeoJSON in pipelines/reference/kystinfo)
- **Location:** s3a://lakehouse/bronze/kystinfo_fairways (plus _source file and _ingested_at) and postgresql://postgres/marley ref.fairways
- **Refresh:** when ref.ports is empty or on demand (marley_pipeline DAG, reference; full snapshot, history in Delta time travel)
- **Licence:** NLOD 2.0 (Kystverket)
- **Personal data:** no
- **Retention:** current snapshot
- **Upstream:** pipelines/reference/kystinfo
- **Downstream:** silver.voyages

| Column | Type | Nullable | Description |
|---|---|---|---|
| `fairway_id` | integer | no |  |
| `name` | text | yes |  |
| `fairway_type` | text | no | Hovedled \| Biled |
| `fairway_number` | text | yes |  |
| `geom` | jsonb | no | GeoJSON LineString, WGS 84 |
| `length_nm` | double precision | no |  |
| `min_lat` | double precision | no |  |
| `min_lon` | double precision | no |  |
| `max_lat` | double precision | no |  |
| `max_lon` | double precision | no |  |

## ref.port_facilities

ISPS port facilities (terminals)

- **Owner:** data-engineering
- **Source:** Kystverket Kystinfo (GeoJSON in pipelines/reference/kystinfo)
- **Location:** s3a://lakehouse/bronze/kystinfo_port_facilities (plus _source file and _ingested_at) and postgresql://postgres/marley ref.port_facilities
- **Refresh:** when ref.ports is empty or on demand (marley_pipeline DAG, reference; full snapshot, history in Delta time travel)
- **Licence:** NLOD 2.0 (Kystverket)
- **Personal data:** no
- **Retention:** current snapshot
- **Upstream:** pipelines/reference/kystinfo
- **Downstream:** silver.voyages

| Column | Type | Nullable | Description |
|---|---|---|---|
| `facility_id` | text | no | e.g. NOBGO-0001 |
| `port_id` | text | no | UN/LOCODE |
| `name` | text | no |  |
| `harbour` | text | yes |  |
| `operator` | text | yes |  |
| `functions` | text[] | no | e.g. {Bulk,Container} |
| `cruise` | boolean | no |  |
| `lat` | double precision | no |  |
| `lon` | double precision | no |  |

## ref.ports

One row per UN/LOCODE port, derived from its ISPS facilities

- **Owner:** data-engineering
- **Source:** Kystverket Kystinfo (GeoJSON in pipelines/reference/kystinfo)
- **Location:** s3a://lakehouse/bronze/kystinfo_ports (plus _source file and _ingested_at) and postgresql://postgres/marley ref.ports
- **Refresh:** when ref.ports is empty or on demand (marley_pipeline DAG, reference; full snapshot, history in Delta time travel)
- **Licence:** NLOD 2.0 (Kystverket)
- **Personal data:** no
- **Retention:** current snapshot
- **Upstream:** pipelines/reference/kystinfo
- **Downstream:** silver.voyages, API GET /ports

| Column | Type | Nullable | Description |
|---|---|---|---|
| `port_id` | text | no | UN/LOCODE, e.g. NOBGO |
| `name` | text | no | Port name |
| `lat` | double precision | no | Centre of the main harbour |
| `lon` | double precision | no | Centre of the main harbour |
| `radius_nm` | double precision | no | Port area radius for arrival detection |
| `aliases` | text[] | no | Upper-case strings matched against the AIS destination |
