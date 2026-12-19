---
title: "MARLEY: weather- and traffic-aware vessel ETA prediction in Norwegian waters"
subtitle: "Technical report: Big Data decision platform (Processus Décisionnel Big Data)"
authors: "Yasser Khattach, Zineb El Ayachi, Omar Haddout. Supervisor: Ayoub Esswidi. Programme 5 AIDS, 2026"
date: "December 2026"
---

# 1. Summary

MARLEY is an end-to-end decision platform that predicts how many minutes a vessel under way needs to reach its
destination port in Norwegian waters. It ingests a live AIS feed, historical AIS archives and weather
observations; stores them in a Delta Lake lakehouse organised in Bronze, Silver and Gold layers behind Great
Expectations quality gates; exposes a Spark SQL OLAP cube; trains a Spark MLlib gradient-boosted tree model
tracked in MLflow; and serves live predictions on a map, in a business dashboard (Superset), in a real-time
monitoring dashboard (Grafana) and through a small AI assistant. One Airflow DAG orchestrates the batch chain.
The whole stack runs in Docker Compose on a 16 GB laptop.

Main results, measured on the running platform:

| Result | Value |
|---|---|
| Model test MAE (time-based split, 3 695 test rows) | **62.0 min** (RMSE 120.4 min) |
| Distance / speed baseline MAE on the same rows | 77.7 min: the model is **20 % better** |
| Crew-reported AIS ETA baseline MAE | 47 207 min (about 33 days): declared ETAs are mostly stale or wrong |
| Live latency, AIS message received to browser | median **1.5 s** (budget 10 s) |
| Vessels seen in one week of live AIS | 5 324; 962 port arrivals detected |
| Quality gate runs | 132, all passed; failed batches are quarantined automatically |

Where the delivered platform differs from the requirements specification, Appendix B.2 lists each change and
why it was made. The main one: the assistant parses questions with rules and a sub-1B model instead of the
LangGraph agent the specification planned.

# 2. Business problem

## 2.1 Context

Every vessel above 300 GT, and every passenger ship, broadcasts its position, speed and course several times a
minute through the Automatic Identification System (AIS), plus a voyage message with its destination and an
estimated time of arrival (ETA) typed by the crew. Port operators, pilots, tug companies and logistics planners use
this ETA to plan berths, pilots and cargo handling.

The declared ETA has three weaknesses. It is typed by hand and often left stale for days (our data shows a mean
error of 33 days on the vessels that broadcast one). It ignores weather, which slows vessels down in the open sea.
And it ignores congestion at the destination. A late or early arrival costs berth time, pilot hours and fuel.

## 2.2 Decision supported and question asked

**Predictive question:** for a vessel under way and bound to a Norwegian port, how many minutes remain until it
arrives, given its track, its type, the weather on its route and the traffic at the port?

**Decision indicators:**

- predicted arrival time per vessel, with the main factors behind it (explainable prediction);
- arrivals per port, per day and per vessel type; busiest ports; voyage and dwell time (Superset);
- live traffic: vessels under way, ETA coverage, positions per minute (Grafana);
- model accuracy against actual arrivals, and drift (Grafana, MLflow).

## 2.3 Why this is a Big Data problem

AIS is high-volume, continuous and noisy: about 740 vessels are moving on the Norwegian coast at any time, each
reporting every 2 to 30 seconds. A month of coastal AIS is tens of millions of rows; the Kystverket archive (HAIS)
holds years. The data arrives both as a stream (live feed) and as files (archives), which calls for both a batch
and a real-time dimension. Arrival detection, weather joins in time and space and feature engineering over tracks
are distributed computations: they are written in Spark and processed in bounded rounds so that backlogs need time,
not memory.

| Flow | Volume |
|---|---|
| Live AIS in Kafka (`ais.raw`) | ~25 MB a day (zstd), up to 2 x 50 messages/s |
| Lakehouse after one week of live data | Bronze 227 MB, Silver 59 MB, Gold 5.3 MB (Delta on MinIO) |
| HAIS history (estimate) | 2-6 M rows a day for the coast |
| Synthetic HAIS generator | 100 vessels x 14 days = 1.2 M rows; 1 000 x 30 days = 26 M rows (~3 GB) |

# 3. Data sources

| Source | Provider, licence | Nature | Access mode | Use |
|---|---|---|---|---|
| Live AIS | Open Waters API (Kystverket via BarentsWatch, NLOD 2.0) | NMEA sentences in JSON | **Stream** (WebSocket) | Live map, live features and scoring, training data after the daily batch read |
| Historical AIS (HAIS) | Kystverket, NLOD 2.0 | CSV or NMEA export files | **Files streamed by Kafka Connect** | Voyages, arrival labels, history |
| Weather | MET Norway Frost API, NLOD 2.0 / CC BY 4.0 | JSON observations per station | REST API, daily batch | Wind, gusts, waves, visibility on the route and at the port |
| Ports, fairways, anchorages | Kystverket Kystinfo, NLOD 2.0 | GeoJSON (EPSG:3575) | Files in Git | Destination matching, arrival detection, distance along the fairway |

Two sources are streaming: the live feed (WebSocket into Kafka) and the HAIS files, which a Kafka Connect source
connector streams line by line into a Kafka topic as soon as they are dropped into the landing folder. Because the
real HAIS export was not yet available during the project, a generator (`pipelines/tools/generate_hais.py`) writes
realistic HAIS files: vessels of seven AIS types sailing offshore legs between eleven real Norwegian ports
(positions taken from the Kystinfo layer), with per-voyage cruise speeds, slow approaches, moorings of realistic
length, one position a minute under way and every three minutes moored. It lets anyone run the full chain offline
and at the scale of their choice.

# 4. Architecture

## 4.1 Overview

![MARLEY architecture: sources, speed and batch layers, medallion lakehouse, serving and restitution](architecture.png)

The platform follows a **Lambda architecture**:

- **Speed layer (seconds).** A Python producer reads the Open Waters WebSocket, decodes NMEA with `pyais` and
  writes three topics to Kafka (KRaft, single node): `ais.raw` (every line, with source and licence), `ais.positions`
  (down-sampled positions) and `ais.static` (compacted, latest static data per vessel). Quix Streams scores every
  position of a vessel bound to a known port with the MLflow champion model and writes `eta.predictions`. Kafka
  Connect JDBC sinks upsert everything into PostgreSQL, which the API pushes to every browser through one shared
  WebSocket feed.
- **Batch layer (daily).** Airflow runs one DAG. Bronze loaders read `ais.raw` and `hais.raw` from the last stored
  Kafka offset and call the Frost API; Spark jobs build Silver and Gold in Delta Lake on MinIO behind Great
  Expectations gates; Gold is published to PostgreSQL; the model is retrained when it drifts.
- **Serving layer.** PostgreSQL is the only serving store: live positions, predictions, Gold aggregates, quality
  results and model metrics. FastAPI serves the React map and the assistant; Superset and Grafana read PostgreSQL
  through a read-only login.

## 4.2 Medallion layers

| Layer | Tables | Content | Quality gate |
|---|---|---|---|
| **Bronze** | `ais_raw`, `hais`, `frost_observations`, `frost_sources`, `kystinfo_*` | Data as received, append-only, no loss: raw line, source, licence, Kafka partition and offset (each message lands once), `_ingested_at`; reference layers keep their source file and `_ingested_at` | Schema and completeness; most `ais_raw` lines must be AIS sentences; unique Kafka offsets |
| **Silver** | `ais_positions`, `vessel_static`, `ais_eta_reports`, `voyages`, `weather_observations`, `weather_stations` | Decoded, typed, cleaned and deduplicated (one position per vessel per 30 s slot); invalid rows quarantined with a reason; voyages and actual arrivals reconstructed | Gates at the entry of Silver: valid MMSI, coordinates, speed, unique keys; voyage durations and distances in range |
| **Gold** | `port_arrivals`, `port_arrivals_daily`, `arrival_cube`, `eta_features`, `eta_reconciliation` | Business tables: arrivals with weather, daily aggregates, OLAP cube, ML feature table, Lambda reconciliation | Join coverage, feature ranges, unique keys, reconciliation status |

Rows rejected on the way into Silver are kept, with a reason, in `quarantine/silver_ais_positions_rejected`:

| Reject reason | Rule (pipelines/transform/rules.py) |
|---|---|
| `invalid_mmsi` | MMSI outside 200 000 000 - 799 999 999 (not a ship station) |
| `invalid_timestamp` | Before 2000, or more than 10 minutes ahead of the batch run (receiver clock wrong) |
| `invalid_position` | Latitude or longitude missing or out of range |
| `invalid_speed` | Faster than 60 knots: a GPS jump, no vessel in these waters sails that fast |

Duplicates (the same message heard by two base stations, or a fix repeated within 30 seconds) are not errors:
they collapse into one position per vessel per 30-second slot.

Silver jobs are incremental: each keeps a watermark on Bronze `_ingested_at`, reads only new rows, and processes a
backlog in rounds of at most 600 000 rows, each committed with its watermark. A crash resumes after the last
round. A failed gate writes the batch to `quarantine/<table>` with its run id, records the result in
`serving.dq_runs` and `serving.dq_results` (shown in Grafana), and fails the task.

## 4.3 Kafka topics and connectors

| Topic | Key | Retention | Producer | Consumers |
|---|---|---|---|---|
| `ais.raw` | none | 7 days | AIS producer (every NMEA line, with source, station and licence) | `bronze.ais_raw` (daily batch read) |
| `hais.raw` | none | 7 days | Kafka Connect SpoolDir source (one record per line of a HAIS file, file name and line number in the headers) | `bronze.hais` (daily batch read) |
| `ais.positions` | MMSI | 1 day | AIS producer (down-sampled positions) | Stream processor, JDBC sinks to `serving.ais_positions` and `serving.vessel_latest` |
| `ais.static` | MMSI | compacted | AIS producer (latest static and voyage data) | Stream processor, JDBC sink to `serving.vessel_static` |
| `eta.predictions` | MMSI | 1 day | Stream processor (ETA, model version, factors) | JDBC sinks to `serving.eta_predictions` (upsert) and `_history` (insert) |
| `dlq.jdbc-sink` | | 7 days | Kafka Connect | Records a sink could not convert, for inspection |

Six connectors run on one Connect worker: five JDBC sinks (upsert or insert into PostgreSQL, errors sent to the
dead-letter topic) and the SpoolDir source. The source watches `data/landing/hais/`, streams each new file once
it is at least 10 seconds old, then moves it to `hais_done/` (or `hais_error/` if it cannot be read); its
position in each file is stored in Connect's offset topic, so a restart resumes mid-file. Connector
configurations are files in `infra/kafka/connectors/`, registered by a one-shot job at every start.

## 4.4 Deployment on one laptop

| Profile | Services (memory limit) | Purpose |
|---|---|---|
| shared | PostgreSQL (1 GB) | Serving store, Airflow, MLflow and Superset metadata |
| `core` | Kafka (1 GB), Kafka Connect (768 MB), AIS producer (256 MB), API + web app + assistant (384 MB), stream processor (256 MB) | Live map and live ETA |
| `batch` | Kafka and Kafka Connect (shared), MinIO (512 MB), Airflow + Spark (3.5 GB), MLflow (768 MB) | Lakehouse, orchestration, training |
| `bi` | Superset (1.5 GB), Grafana (256 MB), roles job | Dashboards |
| `ai` | Ollama (2 GB) | Local LLM for the assistant |

Spark runs in local mode inside the Airflow container with a 1.5 GB heap; Python workers that decode AIS stay
under 256 MB each and spill instead of growing. Two measured incidents (the Docker VM running out of memory during
training) set the final limits. The sum of limits is about 5.7 GB for a live demo (`core` + `ai`) and 8.4 GB for
training (`batch` + `core`); measured use during a Spark job stayed near 5.5 GB, inside Docker Desktop's default
8 GB VM.

## 4.5 Why Lambda, and its limits

MARLEY needs both a long history (months of voyages to learn arrival times, weather joins, an OLAP cube over
months) and a latency of seconds (a vessel's ETA must move with the vessel). This is the textbook case for Lambda:
the batch layer recomputes clean history and the model; the speed layer applies that model to live positions.

Kappa was considered and rejected for three reasons. AIS history arrives as files, not as an event log, so it
would have to be replayed into Kafka and kept there for months. Reprocessing after a change in the arrival rules
would replay the whole history through the stream, which costs far more than a Spark job on Delta. And the
heaviest steps (voyage reconstruction, weather joins, training) are naturally batch.

**Reconciliation in Gold.** The two paths meet in `gold.eta_reconciliation`: every live prediction from the speed
layer (minutes remaining, model version) is matched to the first actual arrival at the predicted port that the
batch layer detected within 72 hours. Each row is `arrived` (with the actual minutes and the error), `pending`
(horizon not over) or `no_arrival` (the vessel never arrived there). Drift monitoring and the retraining decision
read this table. The live stream itself also reaches Gold: `ais.raw` is read into Bronze every day, so live
voyages become history and training data.

**The main Lambda risk, duplicated business logic, is contained.** The feature code is written once in
`ml/features.py` and imported both by the batch training job and by the live scorer, so live features are
computed exactly as in training. Arrival, cleaning and classification rules live once in
`pipelines/transform/rules.py`. The model is exported as plain JSON trees and scored in pure Python in the stream
processor; training checks that the exported trees reproduce Spark's predictions (maximum gap: 0.00 min).

**Limits.** Two code paths must be run and monitored. The speed layer's view is provisional until the next batch
run confirms arrivals (daily). Kafka keeps raw topics for seven days, so the batch must run at least weekly. On one
laptop, Spark runs in local mode and Kafka on one node: the code is distributed, the deployment is not.

## 4.6 Orchestration

One DAG, `marley_pipeline` (daily), runs the whole batch chain, one Spark job at a time to fit the memory budget:

```
ensure_serving_schema
reference   check_reference -> load_kystinfo (only when ref.ports is empty, or on demand)
bronze      frost_to_bronze, hais_topic_to_bronze, ais_raw_topic_to_bronze -> lake_maintenance (weekly)
silver      silver_ais -> silver_voyages; silver_weather
gold        gold_and_publish (arrivals, aggregates, OLAP cube, reconciliation -> PostgreSQL)
ml          measure_accuracy -> train_model (on drift, first run or forced) | no_retraining
```

A failed source does not block the others: Silver reads whatever landed, thanks to its watermarks. Parameters let
an operator rebuild all voyages (`full_rebuild`), force retraining (`force`) or reload the reference layers.

# 5. Technical choices

| Concern | Choice | Why |
|---|---|---|
| Streaming backbone | Apache Kafka 3.9, KRaft, one node | Durable log, replay from offsets, no ZooKeeper; zstd compression and short segments so retention frees disk |
| Ingestion connectors | Kafka Connect: SpoolDir source (HAIS files to `hais.raw`), JDBC sinks (topics to PostgreSQL) | Declarative, restartable from committed offsets; one worker shared by both directions |
| Live producer | Python, `websockets`, `pyais` | The feed is a WebSocket carrying NMEA: a 200-line producer is lighter than NiFi |
| Stream processing | Quix Streams | Pure Python, low memory (256 MB), stateful per vessel |
| Lakehouse | Delta Lake 3.2 on MinIO (S3A) | ACID merges, time travel for audit and reproducibility, schema enforcement |
| Batch and OLAP | Spark 3.5 (local mode), Spark SQL | Same code scales to a cluster; `GROUP BY CUBE` for the analytical cube |
| Data quality | Great Expectations 1.5 | Declarative expectations, results stored and charted |
| ML | Spark MLlib `GBTRegressor` | Strong on tabular data, explainable per prediction (tree-path contributions) |
| MLOps | Airflow 2.10, MLflow (tracking, registry, `@champion` alias) | Scheduled retraining on drift; every run logs parameters, metrics, data versions |
| Serving | PostgreSQL 16 | One store for live and batch views; the BI tools read it directly |
| Restitution | Superset (business), Grafana (real-time), React + MapLibre map | Dashboards provisioned as code from the repository |
| Assistant | Rules first, then a sub-1B local LLM through Ollama | No paid API, no data leaves the laptop |

**Frugality.** The stack uses eight images, three of them built here and each shared by several services. Every
container has a memory limit; profiles (`core`, `batch`, `bi`, `ai`) start only what a task needs. Measured peaks:
Airflow with Spark 3.9 to 4.3 GB during training, Kafka 0.6 GB, Connect 0.35 GB, PostgreSQL 0.1 GB.

**Reliability.** The Kafka-to-Bronze readers resume after the highest offset already stored, in chunks of at most
500 000 messages, each committed before the next; a restart test stops Connect and restarts the broker while AIS
keeps flowing, then checks that no position is lost.

# 6. Data quality gates

Every Spark job validates its batch with Great Expectations before writing. Critical expectations block the
batch (quarantine and task failure); warnings are recorded and charted but let the batch through.

| Gated table | Main expectations |
|---|---|
| `bronze.ais_raw` | Columns present; raw line, partition and offset not null; 99 % of lines timestamped; 95 % match the AIS sentence pattern; Kafka offsets unique |
| `bronze.hais` | Mapped columns present after the CSV split; source file not null |
| `bronze.frost_observations` | HTTP status 200 or 404; response body present |
| `silver.ais_positions` | MMSI, latitude, longitude, speed and course in range; source live or hais; one row per vessel and 30 s slot |
| `silver.vessel_static` | One row per MMSI; vessel type in the known set; length and draught plausible (warning) |
| `silver.weather_observations` | One row per station, element and time; values and coordinates present (warning) |
| `silver.voyages` | Unique voyage id; duration, dwell and distance in range; arrival after departure |
| `gold.port_arrivals` | Keys not null; vessel type and weather condition in their sets; durations and wind in range; join coverage (warning) |
| `gold.arrival_cube` | Dimensions not null; at least one arrival per cell; one row per combination |
| `gold.eta_features` | Labels between 0 and 72 h; distances, speeds and course deviation in range; one row per voyage and time |
| `gold.eta_reconciliation` | One row per prediction; status in its set; actual minutes between 0 and 72 h |

Results land in `serving.dq_runs` (one row per gate run) and `serving.dq_results` (one row per expectation). Over
the first week, 132 gate runs passed. A unit test injects a batch of non-AIS lines and checks that it is
quarantined and that the next run does not read it again.

# 7. Analytics: the OLAP cube

`gold.arrival_cube` is computed with Spark SQL over the temporary view of Gold arrivals:

```sql
SELECT ..., GROUPING_ID(port_id, vessel_type, arrival_month, weather_condition) AS grouping_level,
       COUNT(*) AS arrivals, COUNT(DISTINCT mmsi) AS vessels,
       AVG(duration_min), PERCENTILE_APPROX(duration_min, 0.5), AVG(dwell_min), AVG(distance_nm), AVG(wind_speed)
FROM port_arrivals
GROUP BY CUBE (port_id, vessel_type, arrival_month, weather_condition)
```

The four dimensions (port, vessel type, month, weather condition) give 16 grouping levels, from single cells to
the grand total; a total shows `ALL` in place of the dimension it sums over. After one week of live data the cube
holds 1 990 cells over 962 arrivals. Superset reads it for the "voyage time by weather" chart and the port x
weather pivot. Arrivals by vessel type: passenger 349, cargo 225, high-speed craft 150, service 103, other 63,
unknown 35, fishing 20, tanker 17 (leisure craft are excluded from Gold).

# 8. Machine learning

## 8.1 Labels

An arrival is detected in Silver when a vessel that was sailing (outside every port, at 3 knots or more) stops
inside a port's area (below 1 knot, or moored) for at least 10 minutes, without a coverage gap of more than 30
minutes before it. Each position of the vessel between its departure and that arrival becomes a training row whose
label is the number of minutes until the arrival (sampled every 5 minutes, horizon at most 72 h).

Only the final leg of each voyage is kept: rows start at the end of the last stop of 10 minutes or more outside
the destination port area. Without this rule a ferry's round trip, or a vessel that waits at anchor or at another
quay before heading in, produced labels that included those stops: the minutes remaining were no longer predictable
from the position. An investigation of the 0-10 nm error found that such voyages caused all of it (port-to-port
voyages had an MAE of 13.8 min there, round trips 74 min, voyages of unknown origin 86 min) and that the model was
padding every prediction to hedge them. Waiting inside the destination port area stays in the label, because that
is how an arrival is defined (first stop at a berth).

## 8.2 Feature engineering

| Group | Features |
|---|---|
| Voyage | remaining distance (nm), distance / speed (min), current speed, average speed over 1 h, closing speed over 1 h, course deviation from the bearing to the port |
| Geography | distance to the nearest fairway, number of anchorages near the port |
| Vessel | type, length, draught (AIS static data) |
| Weather | wind speed and direction, gusts, wave height, visibility at the nearest Frost station (within 30 nm and 90 min) |
| Traffic | vessels heading to the same port, arrivals at the port over the last 7 days |
| Time | hour, day of week, month |

The model predicts the ratio between the actual time and the naive distance / speed estimate, which keeps the
target on one scale across short and long voyages; the prediction is converted back to minutes.

## 8.3 Training and evaluation protocol

- Time-based split by voyage: the newest 20 % of arrivals form the test set (test from 2026-12-06 21:04 UTC), so
  the model is always evaluated on voyages after those it learned from.
- `GBTRegressor`: 80 trees, depth 6, step 0.1, subsampling 0.8, 64 bins, seed 42.
- Two baselines the model must beat: distance / speed, and the crew-reported AIS ETA.
- MAE and RMSE in minutes, overall, by distance band and by weather condition.
- A version that beats every measurable baseline is registered as `@champion` in MLflow and exported to the stream
  processor; MLflow also logs the Delta versions of the training tables (`eta_features` v16, `voyages` v10).

## 8.4 Results

Champion model (run of 2026-12-19, MLflow version 6, 927 voyages, 11 796 training rows, 3 695 test rows):

| Metric | Value |
|---|---|
| Test MAE | **62.0 min** |
| Test RMSE | 120.4 min |
| Distance / speed baseline MAE | 77.7 min |
| AIS ETA baseline MAE | 47 207 min (rows with an AIS ETA for the voyage's destination: 36 %) |
| Model MAE on the rows that have an AIS ETA | 66.0 min |

| Breakdown | MAE (min) |
|---|---|
| Remaining distance 0-10 nm | 60.5 |
| 10-50 nm | 65.1 |
| 50-150 nm | 55.8 |
| Calm weather | 70.6 |
| Moderate wind | 155.1 (few test rows) |
| Weather unknown | 57.5 |

Training history in MLflow (experiment `marley-eta`):

| Run | Date | Voyages | Train / test rows | Test MAE (min) | Distance / speed baseline (min) |
|---|---|---|---|---|---|
| 1 | 2026-12-05 | | | 1.0 | (no parameters logged: pipeline smoke test) |
| 2 | 2026-12-06 | 65 | 311 / 111 | 19.9 | 24.6 |
| 3, 4 | 2026-12-06 | 262 | 1 947 / 978 | 72.3 | 82.8 |
| 5 | 2026-12-10 | 928 | 12 764 / 3 978 | 80.3 | 95.4 |
| 6, 7 (champion) | 2026-12-19 | 927 | 11 796 / 3 695 | 62.0 | 77.7 (final leg only, see 8.1) |

The model beat the distance / speed baseline at every size of data (by 19 %, 13 %, 16 % and 20 %). The absolute MAE rose
as more voyages arrived because the baseline's error rose too: larger test sets contain longer and more varied
voyages. Absolute numbers from small test sets are therefore not comparable, which is why the evaluation reports
the error by distance band and refuses to compare a baseline that covers fewer than 50 test rows.

Runs 5 and 6 use the same voyages (928 and 927) and the same test cut-off; run 6 only drops the rows before the final leg
(section 8.1). Its test set is therefore smaller and cleaner, and the drop from 80.3 to 62.0 min is partly an
easier test set: the baseline fell from 95.4 to 77.7 min on the same rows. The fair comparisons are the margin over
the baseline, which grew from 16 % to 20 %, and the near-port error, which fell from 72.6 to 60.5 min (also measured on the cleaner rows).

Run 7 retrained on the same data after a code review restricted the AIS ETA baseline to reports whose destination
matches the voyage's port (a report for another destination says nothing about this arrival). The model's metrics
did not change; the baseline now covers 36 % of the test rows instead of 86 %, and its MAE fell from 71 021 to
47 207 min, still about 760 times the model's.

The model beats the distance / speed baseline by 20 % and the declared ETA by three orders of magnitude: most
declared ETAs are stale (a past voyage) or placeholders. Errors are largest in moderate wind, which has few
training rows after one week of data and is the main argument for loading the HAIS history. RMSE is about twice
the MAE: waits inside the destination port area before reaching a berth (median 43 min where they occur) dominate
the remaining near-port error and the squared error; anchorage features help but do not see berth availability.

## 8.5 Monitoring and retraining

Every live prediction is logged (`serving.eta_predictions_history`, 42 950 predictions between 6 and 17
December). Each day the Gold job reconciles them with actual arrivals; the `ml` group of the DAG computes the
rolling MAE over seven days, stores it in `serving.model_metrics` (Grafana) and retrains when it exceeds the
champion's test MAE by more than 20 %, when no model exists, or on demand. Each prediction is explained: the stream
processor publishes the five features that moved it most, in minutes (tree-path contributions, base value plus
contributions equals the prediction), shown on the map and quoted by the assistant.

# 9. Restitution

- **Live map (React, MapLibre):** vessels under way, their track and destination, MARLEY's ETA next to the AIS
  ETA, the main factors, and a 24-hour traffic density layer. A new position reaches the browser in 1.5 s (median,
  measured by the end-to-end tests).
- **Superset, "MARLEY: port traffic and arrivals":** arrivals per day by vessel type, busiest ports, latest
  arrivals, median voyage time, live traffic mix, and the cube charts (voyage time by weather, port x weather pivot).
- **Grafana, "MARLEY monitoring" (refresh 30 s):** speed layer (live vessels, last position written, positions per
  minute, ETA coverage), quality gates (pass rate, quarantined batches, latest gate per table, failed
  expectations), model accuracy and drift.
- **Assistant:** answers questions on vessels, ports, ETAs and weather from the database, cites the data used and
  says when data is missing.

Both dashboards are provisioned from files in the repository; editing only the UI is reset at the next start.

| Question asked by the business | Where it is answered |
|---|---|
| Which vessels will arrive at Bergen in the next hours, and when? | Live map (filter by destination), assistant |
| Why is this vessel predicted late? | Factors on the map: e.g. low closing speed, strong wind, traffic to port |
| Which ports are busiest, for which vessel types, and when? | Superset: busiest ports, arrivals per day, cube by month |
| Does weather lengthen voyages? | Superset: voyage time by weather condition (cube) |
| Is the live feed healthy right now? | Grafana: last position written, positions per minute |
| Can the data be trusted today? | Grafana: gate pass rate, quarantined batches, failed expectations |
| Is the model still accurate? | Grafana: rolling MAE against the registered test MAE, drift flag; MLflow |

# 10. Governance, security and GDPR

## 10.1 Metadata catalogue

Every table has a YAML data contract in `governance/contracts/` (28 tables): owner, source, location, refresh,
licence, personal data, retention, partitioning, lineage, schema and quality gates. A test in CI checks that every
PostgreSQL table has a contract, that each documented schema matches the DDL column for column, and that lineage
only names catalogued tables. An excerpt of the contract of the reconciliation table:

```yaml
table: gold.eta_reconciliation
owner: ml
location: s3a://lakehouse/gold/eta_reconciliation
published_to: serving.eta_reconciliation
refresh: daily (marley_pipeline DAG, gold.gold_and_publish; last 14 days of predictions, full rebuild)
contains_personal_data: false
gdpr_note: Leisure craft (ship types 36, 37) excluded unless GOLD_EXCLUDE_LEISURE=false.
lineage:
  upstream: [serving.eta_predictions_history, gold.port_arrivals, silver.vessel_static]
  downstream: [serving.eta_reconciliation, serving.model_metrics (drift, FR-10)]
schema:
- {name: mmsi, type: bigint, nullable: false, description: Vessel}
- {name: predicted_min, type: double precision, nullable: false, description: Speed layer, minutes remaining}
- {name: status, type: text, nullable: false, description: arrived | pending | no_arrival}
```

`governance/catalog.py` renders the contracts as a browsable catalogue
(`governance/CATALOG.md`) with an index, a lineage graph and one section per table; CI fails when it is stale.

## 10.2 Security

- Every published port is bound to `127.0.0.1`.
- Secrets live in `.env`, kept out of Git; each container receives only the variables it needs; Kafka Connect
  configurations reference passwords through an environment provider instead of holding them.
- PostgreSQL roles: `admin` (owns the tables; pipelines, Connect, API), `engineer` (read-only on serving and
  reference tables), `analyst` (read-only on Gold aggregates and reference data) and `marley_bi`, the login of
  Superset and Grafana: read-only sessions, 10 connections, 60 s statement timeout.
- Audit: Delta time travel on every lake table; every quality gate result is stored.

## 10.3 GDPR

MARLEY processes vessel data, not data about people: no crew or passenger data is collected. The only indirect
link is the MMSI of a leisure craft, which can point to its owner. The record of processing activities
(`governance/gdpr/register.md`, GDPR art. 30) lists purpose, legal basis (legitimate interest, with a balancing
test), retention and measures for each activity. Measures:

- **Minimisation:** leisure craft are excluded from Gold, the layer used by dashboards, the cube, the model and
  the reconciliation.
- **Retention enforced in code:** a weekly purge deletes Bronze, Silver and quarantine rows older than 365 days,
  then `VACUUM` removes their files once they leave the 30-day time-travel window; the API prunes live positions
  after three days and prediction history after 14; Kafka keeps raw topics seven days.
- **Rights requests:** a leisure craft's MMSI can be deleted from Bronze and Silver (Delta `DELETE`, then
  `VACUUM`) and from the serving tables; Gold holds none.
- **No transfer:** everything runs on one laptop; the assistant's LLM is local.

# 11. Testing and quality of the code

- Unit tests: AIS decoding, Kafka offset planning, arrival rules, Kystinfo parsing, drift decision, features,
  exported trees and evaluation, the API, the producer, the stream processor and the assistant.
- End-to-end Spark test on synthetic AIS (Bronze to Gold on local Delta): deduplication, quarantine, destination
  matching, voyage and arrival detection, weather join, cube, GDPR exclusion, Lambda reconciliation, retention purge,
  idempotent reruns.
- End-to-end tests against the running stack: positions reach a WebSocket client within seconds, REST and live feed
  agree, ten maps share one feed.
- CI (GitHub Actions): lint (ruff), all unit tests, data contracts against the schema, catalogue freshness, web
  build, Compose validation for every profile.

# 12. Limits and future work

| Limit | Consequence | Next step |
|---|---|---|
| One week of live history; HAIS export not yet obtained | Few voyages in strong wind; the model learns little about weather | Load HAIS (the Kafka Connect path is ready) and retrain |
| Weather from coastal stations only | Conditions at sea are approximated | Add MET Norway forecast grids along the route |
| Local Spark, single-node Kafka | No fault tolerance, no horizontal scaling | Same code on a Spark cluster and a three-broker Kafka |
| Waiting in the port area before berthing not modelled | Remaining near-port error, long tail (RMSE twice the MAE) | Berth schedules or port call data as a feature |
| Speed layer provisional until the daily batch | Accuracy known with one day of delay | Hourly micro-batches of the Gold reconciliation |
| Declared destinations are free text | Unmatched destinations get no prediction | Learn the destination from the track |
| Leisure MMSI in Bronze, Silver and live tables | Indirect personal data kept up to 365 days | Pseudonymise MMSI of leisure craft at ingestion |

# 13. Conclusion

MARLEY covers the full decision chain required by the specification: streaming ingestion through Kafka and Kafka
Connect, a Delta lakehouse with Bronze, Silver and Gold layers and Great Expectations gates, a Spark SQL cube, a
Spark MLlib model that beats its baselines, one Airflow DAG with MLflow tracking, a business dashboard, real-time
monitoring, and governance with a catalogue, roles and GDPR measures enforced in code. The Lambda architecture
fits a problem that needs both history and seconds of latency, and its main risks are handled explicitly: the
paths are reconciled in Gold, and the business logic is written once.

# Appendix A. How to run

```bash
cp .env.example .env                                     # fill in the change-me values
docker compose --profile core up -d --build              # live AIS -> Kafka -> PostgreSQL -> API + map
docker compose --profile batch up -d --build             # MinIO, Kafka Connect, Airflow + Spark, MLflow
docker compose exec airflow python /opt/marley/pipelines/tools/generate_hais.py   # sample history
# Airflow (http://localhost:8080): trigger marley_pipeline
docker compose --profile bi up -d                        # Superset, Grafana
```

# Appendix B. Compliance with the specification

## B.1 Course requirements

| Requirement (cahier des charges) | Where MARLEY meets it |
|---|---|
| Streaming ingestion with Kafka Connect, Debezium or NiFi | Kafka Connect SpoolDir source (HAIS files to `hais.raw`) and JDBC sinks; live AIS stream into Kafka |
| At least one streaming or CDC source | Open Waters WebSocket (live AIS), HAIS files streamed by Kafka Connect |
| Delta Lake or Iceberg | Delta Lake 3.2 on MinIO, every lake table |
| Quality with Great Expectations, at the entry of Silver | Gates on every Bronze batch before Silver, and on Silver and Gold (section 6) |
| Bronze: raw, lossless, ingestion time and source | Raw lines, Kafka offsets, `_ingested_at`, `source`, `_source_file` (section 4.2) |
| Silver: cleaned, deduplicated, typed | Decoding, typing, rejects with reasons, 30 s slot deduplication |
| Gold: business tables used by SQL, ML and dashboards | Arrivals, aggregates, cube (Superset), features (ML), reconciliation (monitoring) |
| Analytical cube in Spark SQL | `GROUP BY CUBE` over four dimensions (section 7) |
| Spark MLlib model with feature engineering, evaluated | GBT, 21 features, time split, two baselines (section 8) |
| Whole chain in an Airflow DAG, MLflow tracking | `marley_pipeline`; MLflow tracking and registry (section 4.6, 8.5) |
| Business dashboard and real-time monitoring | Superset, Grafana with 30 s refresh (section 9) |
| Metadata catalogue, security, GDPR | Contracts and `CATALOG.md`, roles, register, purge (section 10) |
| Lambda: both paths and their reconciliation in Gold | Speed and batch layers; `gold.eta_reconciliation` (section 4.5) |
| Architecture diagram and justification with limits | Figure 1, section 4.5 |
| Repository with README, docker-compose, data or generator | README, `docker-compose.yml`, `pipelines/tools/generate_hais.py` |
| Runs locally with Docker Compose | Four profiles within a 16 GB budget (section 4.4) |

## B.2 Changes from the requirements specification

The requirements specification (MARLEY Requirements Specification, 2026) was written before Sprint 1. Every
acceptance criterion of its section 15 is met; the design changed in the following places.

| Specification | Delivered | Why |
|---|---|---|
| One LangGraph agent with four tools and a small local LLM of 3-4B parameters (sections 4, 6, 10) | An assistant that parses each question with rules (keywords, MMSIs, the port list) and calls a 0.8B model (`qwen3.5:0.8b`) through Ollama only when the rules cannot tell; the model fills a small JSON schema (intent and names), then one call to the MARLEY API and a fixed template produce the answer. No LangGraph. | The questions are about structured data and fit six intents, so a tool-calling loop adds an LLM round trip per step for no gain, and needs a model large enough to call tools reliably. With rules first, most questions are answered without the LLM; when it is used it writes about 30 tokens, which a 0.5 GB model does on the 16 GB budget next to the batch profile. The model never writes a number: every value comes from the API and is cited, so it cannot invent data. |
| Agent tools: vessel status, ETA and factors, arrivals for a port, weather on route | The same four, as intents over the API, plus weather at a port and help | Same coverage; intents replace tools because the LLM does not call them |
| Kafka Connect as JDBC sink only (section 4) | JDBC sinks, plus a SpoolDir source that streams HAIS files into `hais.raw` | The course asks for a streaming source through the ingestion tool; Kafka offsets give the HAIS files the same replay as live AIS, and each line lands once in Bronze |
| HAIS export from Kystverket as the source of history and labels (section 5) | The HAIS path is built and tested, but the real export was not obtained during the project; `generate_hais.py` writes realistic files to exercise it, and the model results come from the live AIS collected since 6 December | The export was not available during the project; loading it needs no code change, only dropping the files in `data/landing/hais/` (section 12) |
| Voyage features include elapsed time and average speed so far (section 9) | Average speed and closing speed over the last hour; no elapsed time | Live, a vessel is often first seen mid-voyage, so its departure time is unknown: the feature would differ between training and serving |
| Weather on the remaining route (section 9) | Observations at the nearest Frost station, within 30 nm and 90 min of the position | Frost serves station observations, not conditions along a route; route forecasts are future work (section 12) |

# Appendix C. Glossary

| Term | Meaning |
|---|---|
| AIS | Automatic Identification System: radio messages broadcast by ships (position, speed, identity, voyage) |
| MMSI | Maritime Mobile Service Identity: the nine-digit identifier of a ship station |
| ETA | Estimated time of arrival |
| HAIS | Kystverket's historical AIS archive |
| NMEA | The sentence format AIS messages travel in (e.g. `!AIVDM,...`) |
| UN/LOCODE | Five-letter port code, e.g. NOBGO for Bergen |
| KRaft | Kafka's built-in consensus, replacing ZooKeeper |
| Medallion | Bronze (raw), Silver (clean), Gold (business) lakehouse layers |
| GBT | Gradient-boosted trees |
| MAE / RMSE | Mean absolute error / root mean squared error, here in minutes |
| Champion | The registered model version served live (MLflow alias) |

# Appendix D. Repository map

| Path | Content |
|---|---|
| `services/` | AIS producer, stream processor, API (+ web app build), assistant, React web app |
| `pipelines/ingestion` | Bronze loaders (Kafka topics, Frost, Kystinfo) |
| `pipelines/transform` | Silver and Gold jobs, rules, OLAP cube SQL, maintenance and retention |
| `pipelines/quality` | Great Expectations suites and gates |
| `pipelines/dags` | `marley_pipeline` |
| `pipelines/tools` | Synthetic HAIS generator |
| `ml/` | Dataset, features, training, evaluation, export |
| `governance/` | Contracts, catalogue, GDPR register, tests |
| `infra/` | Kafka (+ connectors), PostgreSQL, Airflow, Superset, Grafana, MinIO configuration |
| `docs/` | This report, slides, demo script, proposal sheet, contribution sheet, diagram |
