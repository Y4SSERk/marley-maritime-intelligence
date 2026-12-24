# Project proposal sheet: MARLEY

**Team:** Yasser Khattach, Zineb El Ayachi, Omar Haddout. **Supervisor:** Ayoub Esswidi. **Programme:** 5 AIDS, 2026.

**Title and business problem.** *MARLEY: weather- and traffic-aware vessel ETA prediction in Norwegian waters.*
The arrival time (ETA) that vessels broadcast in AIS is typed by the crew, often stale and blind to weather and
port congestion. Port operators, pilots and logistics planners need an estimate that updates as the vessel moves.

**Data sources.**

| Source | Nature | Estimated volume | Access mode |
|---|---|---|---|
| Live AIS (Open Waters, Kystverket data, NLOD 2.0) | NMEA positions, static and voyage data | ~740 moving vessels, up to 100 messages/s, ~25 MB/day compressed | **Stream** (WebSocket into Kafka) |
| Historical AIS (Kystverket HAIS) | Archived AIS, CSV or NMEA files | 2-6 M rows/day for the coast (estimate) | Files streamed by **Kafka Connect** |
| MET Norway Frost | Wind, gusts, waves, visibility per station | Thousands of observations/day | REST API, daily batch |
| Kystverket Kystinfo | 253 ports, 631 facilities, fairways, anchorages | Static GeoJSON | Files |

**Architecture: Lambda.** We need both a long history (voyages, weather joins, training) and seconds of latency
(an ETA that follows the vessel). A speed layer (Kafka, Quix Streams, Kafka Connect, PostgreSQL) scores live
positions; a batch layer (Airflow, Spark, Delta Lake on MinIO) builds Bronze, Silver and Gold behind Great
Expectations gates and trains the model. Both meet in Gold, where live ETAs are reconciled with actual arrivals.
Kappa is rejected: history arrives as files, and replaying months of AIS through Kafka for each logic change costs
more than a Spark job on Delta.

**Predictive question and decision indicators.** How many minutes until a vessel under way reaches its destination
port? Model: Spark MLlib gradient-boosted trees on voyage, vessel, weather, traffic and time features, which must
beat two baselines (distance / speed, declared AIS ETA) on a time-based split (MAE, RMSE in minutes).
Indicators: predicted arrival per vessel with its main factors; arrivals, voyage and dwell time per port, vessel
type, month and weather (Spark SQL cube, Superset); live traffic, quality gates and model drift (Grafana).

**Personal data and GDPR.** No crew or passenger data. Only indirect link: the MMSI of a leisure craft. Measures:
leisure craft excluded from Gold; retention of 365 days enforced by a weekly purge; GDPR art. 30 register with
legal basis (legitimate interest) and balancing test; read-only BI login; everything local.

**Workstreams and stack.** The project is carried out as collective work, organised in three
workstreams.

| Workstream | Scope |
|---|---|
| Ingestion, lakehouse and quality | Architecture and Docker Compose; Kafka, Kafka Connect, AIS producer; Bronze/Silver/Gold Spark jobs; Great Expectations; Airflow DAG |
| Analytics and ML | Labels, features, weather join; GBT model, baselines, evaluation; MLflow registry, live scoring, drift; AI agent |
| Visualisation and governance | FastAPI + React map, agent chat; Superset and Grafana dashboards; catalogue, security, GDPR; tests and reporting |

Stack: Kafka 3.9 (KRaft), Kafka Connect, Quix Streams, Delta Lake 3.2 on MinIO, Spark 3.5, Great Expectations 1.5,
Spark MLlib, MLflow, Airflow 2.10, PostgreSQL 16, Superset, Grafana, FastAPI, React, all in Docker Compose on a
16 GB laptop.
