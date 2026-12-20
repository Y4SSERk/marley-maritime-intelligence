# MARLEY requirements

The project brief: constraints, requirements, specifications, build plan and acceptance criteria.
For running the project, see the [README](../README.md).

## Constraints

| Rule | Meaning in practice |
|---|---|
| **One laptop, 16 GB RAM** | Everything runs locally through Docker Compose profiles; start only the profile a task needs |
| **Zero cost** | Free data sources, open-source tools and a local LLM; no paid APIs |
| **One component per need** | Don't add a service unless it adds value the stack lacks |
| **One ML model** | A single gradient-boosted regressor, done well |
| **English only** | Code, docs and UI |

**Out of scope, so don't build it:** Kubernetes, cloud deployment, paid APIs, several competing models or other ML use cases, multi-agent systems, vector DBs or RAG, Spark Structured Streaming, Flink, NiFi, Debezium.

## Functional requirements

| ID | Requirement | Priority |
|---|---|---|
| FR-01 | Ingest the live Open Waters AIS stream into Kafka continuously | Must |
| FR-02 | Load HAIS history and Frost weather into Bronze on a schedule | Must |
| FR-03 | Clean, deduplicate and validate AIS; reconstruct voyages and actual arrivals | Must |
| FR-04 | Join voyage segments with the nearest weather in time and space | Must |
| FR-05 | Train, evaluate and register the ETA model | Must |
| FR-06 | Serve live ETA predictions for vessels under way | Must |
| FR-07 | Show vessels, tracks and predicted ETAs on a live map | Must |
| FR-08 | Dashboards for traffic, port arrivals, model accuracy and data quality | Must |
| FR-09 | Answer vessel, port and ETA questions through an AI agent | Should |
| FR-10 | Compare predictions with actual arrivals and alert on drift | Should |
| FR-11 | Show the main factors behind each prediction | Could |

## Non-functional requirements

- **Reliability:** stream processing resumes from Kafka offsets after a restart without data loss.
- **Reproducibility:** one command per profile, pinned versions, and MLflow records the data version and parameters.
- **Maintainability:** typed Python and TypeScript, tests on transformations and the API, and a README per service.
- **Coverage:** with a token, live AIS covers the Norwegian coast out to roughly 50-100 km (`OPENWATERS_STREAMS`), within Open Waters rate limits; without one, only the reference-port approaches. Kystverket's open data (the main source) excludes fishing vessels under 15 m and leisure craft under 45 m. ETA is scored for vessels bound to the reference ports.
- **Latency:** a new AIS position updates the map and ETA within seconds. Measured 2026-12-03 on the live feed: median
  1.5 s from the producer receiving a position to the browser (`tests/e2e`, budget 10 s).

## ML model

**Target:** minutes remaining until a vessel under way reaches its destination port.

**Pipeline:** labels (arrivals detected in HAIS voyages) → features → baselines → train GBT (Spark MLlib) → evaluate → register (MLflow) → serve in Quix and monitor drift → retrain through Airflow when rolling MAE degrades.

| Feature group | Features |
|---|---|
| Voyage | Remaining distance, current speed, average speed so far, course deviation, elapsed time |
| Vessel | Type, length, draught (AIS static data) |
| Weather | Wind speed and direction, wave height, visibility on the remaining route |
| Traffic | Vessels heading to the same port, recent arrival rate at that port |
| Time | Hour of day, day of week, season |

**Baselines the model must beat:** (1) the crew-reported AIS ETA, and (2) distance ÷ speed.

**Evaluation:** a time-based split (train on older voyages, test on recent ones). Report MAE and RMSE in minutes, broken down by distance band and weather condition.

## Web app and agent

| Component | Spec |
|---|---|
| Map view | Vessels under way, their track and destination, and the predicted ETA next to the AIS ETA |
| Chat view | Plain-language questions; answers cite the data used and say when data is missing |
| Assistant | Text to query behind FastAPI: rules first, a sub-1B local LLM through Ollama when needed |
| Agent tools | (1) vessel status, (2) ETA prediction and its factors, (3) arrivals for a port, (4) weather on route |

## Build plan (3 one-week sprints)

### Sprint 1: Data flowing
- Compose `core` profile, Kafka and the AIS producer
- MinIO + Delta, Bronze loaders for HAIS and Frost, Airflow skeleton
- EDA on a HAIS sample, arrival-detection rule, label definition, baseline design
- Repo, CI, conventions, draft catalogue and GDPR register
- FastAPI and the live map view

**Exit:** live vessels on the map, Bronze tables for AIS, HAIS and Frost, and the data access questions closed.

### Sprint 2: Model trained
- Silver voyages, Gold tables and Great Expectations gates
- Kafka Connect sink, Spark SQL cube and Airflow DAGs
- Weather join, feature table, baselines, GBT model with time-split evaluation, MLflow registry
- Superset dashboards on Gold, Grafana pipeline panels, catalogue entries per table

**Exit:** a registered model with MAE below both baselines, and dashboards on real data.

### Sprint 3: Live and delivered
- Retraining DAG, restart and offset tests, memory tuning for 16 GB
- Live scoring in Quix, drift alert, model report and prediction factors
- Text-to-query assistant with templated, cited answers, and the chat widget in React
- End-to-end tests and the demo script

**Exit:** every acceptance criterion below is shown in the final demo.

## Acceptance criteria (definition of done)

- [ ] Live AIS from Open Waters flows through Kafka to the map without manual action
- [ ] Bronze, Silver and Gold tables exist, are documented and pass their quality gates
- [ ] The ETA model beats both baselines on the time-based test set
- [ ] Live ETAs are served and checked against actual arrivals
- [ ] Airflow runs the batch pipelines and retraining; MLflow holds the registered model
- [ ] Superset and Grafana answer the business and monitoring questions
- [ ] The agent answers from real data and admits when data is missing
- [ ] The full stack starts on a 16 GB laptop with documented commands
