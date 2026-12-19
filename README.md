# MARLEY

**Weather- and traffic-aware vessel ETA prediction in Norwegian waters.**

MARLEY predicts the minutes remaining until a vessel under way reaches its destination Norwegian port. It combines live AIS positions, historical voyages and weather into **one explainable ETA model**, served live on a map and through an AI agent.

**Why:** the ETA broadcast in AIS is typed by the crew. It is often stale and ignores weather and congestion. MARLEY gives an estimate that updates as the vessel moves.

---

## Constraints (read first)

| Rule | Meaning in practice |
|---|---|
| **One laptop, 16 GB RAM** | Everything runs locally through Docker Compose profiles; start only the profile a task needs |
| **Zero cost** | Free data sources, open-source tools and a local LLM; no paid APIs |
| **One component per need** | Don't add a service unless it adds value the stack lacks |
| **One ML model** | A single gradient-boosted regressor, done well |
| **English only** | Code, docs and UI |

**Out of scope, so don't build it:** Kubernetes, cloud deployment, paid APIs, several competing models or other ML use cases, multi-agent systems, vector DBs or RAG, Spark Structured Streaming, Flink, NiFi, Debezium.

---

## Repository layout

```
docker-compose.yml          one stack, four profiles: core | batch | bi | ai
.env.example                every setting and secret (copy to .env)
infra/                      configuration for off-the-shelf services
  postgres/init/            databases + serving schema (serving.*, ref.*)
  kafka/                    one image for broker + Connect: topics, connect.properties, connectors/*.json
  airflow/                  Airflow + Spark + MLflow image (also runs the mlflow service)
  minio/ mlflow/ superset/ grafana/ scripts/
services/
  Dockerfile                one image for every Python service (api, ais-producer, ...)
  ais-producer/   ✅        live AIS: Open Waters WebSocket -> Kafka (ais.raw, ais.positions, ais.static)
  api/            ✅        FastAPI: vessels, ETA, ports, weather, /ws/live (shared live feed), /agent/chat;
                            also serves the web app build
  stream-processor/  ✅     Quix Streams: live ETA + factors from the champion model -> eta.predictions
  agent/          ✅        Text-to-query assistant over the API, small local LLM through Ollama (runs in the api)
  web/            ✅        React + TypeScript + MapLibre: live map and agent chat (see its README)
pipelines/
  ingestion/      ✅        Bronze loaders: Frost, HAIS topic (fed by Kafka Connect), raw AIS topic, Kystinfo reference
  transform/      ✅        Silver (positions, static, weather, voyages + arrivals), Gold, Spark SQL OLAP cube
  quality/        ✅        Great Expectations gates between layers, quarantine, results in serving.dq_*
  monitoring/     ✅        live ETA accuracy vs actual arrivals, retraining decision
  dags/           ✅        marley_pipeline (daily): reference -> bronze -> silver -> gold -> ml, in one DAG
  tools/          ✅        generate_hais.py: realistic synthetic HAIS files, so the batch chain runs without the export
  config/                   frost.yaml (stations, elements), hais.yaml (HAIS CSV column mapping)
  reference/kystinfo/       Kystverket GeoJSON: ISPS port facilities, fairways, anchorages (see its README)
  tests/                    unit tests + an end-to-end Spark test on synthetic AIS
ml/               ✅        ETA features (shared by training and live scoring), Gold feature table, GBT training,
                            baselines, evaluation, MLflow registry, export for live scoring
governance/       ✅        28 data contracts (checked against the DB schema), generated catalogue (CATALOG.md),
                            GDPR register, roles
tests/e2e/        ✅        end-to-end tests against the running stack (live feed latency, REST, web app)
docs/                       demo script, technical report, slides, proposal sheet, contribution sheet, diagram
.github/workflows/ci.yml    unit tests, contract checks, web build, Compose validation
data/landing/hais/          drop HAIS export files here; Kafka Connect streams them and moves them to hais_done/
```

## Quick start

```bash
cp .env.example .env                                   # then fill in the change-me values
docker compose --profile core up -d --build            # live AIS -> Kafka -> PostgreSQL -> API + web app
docker compose --profile batch up -d --build           # MinIO, Airflow (+ Spark local), MLflow
docker compose --profile bi up -d --build              # Superset, Grafana (dashboards provisioned)
docker compose --profile ai up -d                      # Ollama; then pull the agent's model once:
docker compose exec ollama ollama pull qwen3.5:0.8b   # the AGENT_MODEL in .env
```

**No HAIS export yet?** Generate a realistic sample (vessels sailing between 11 Norwegian ports), then trigger
the `marley_pipeline` DAG in Airflow: Kafka Connect streams the files into `hais.raw`, and the DAG takes them
through Bronze, Silver, Gold and training.

```bash
docker compose exec airflow python /opt/marley/pipelines/tools/generate_hais.py --vessels 100 --days 14   # ~1.2 M rows
```

**Docker footprint.** The stack uses 8 images, and the 3 built here are each shared by several services
(`marley/kafka`, `marley/app`, `marley/airflow`; see the header of `docker-compose.yml`). Builds keep the pip
cache in BuildKit, so a rebuild downloads only what changed. Container logs are capped at 30 MB each, and
telemetry and update checks are off. Kafka compresses with zstd and every topic rolls segments every few hours, so
retention really frees disk.

| UI | URL |
|---|---|
| **Web app** (live map + agent chat) | http://localhost:8000 |
| API docs | http://localhost:8000/docs |
| Kafka Connect | http://localhost:8083/connectors |
| Airflow | http://localhost:8080 (user `admin`, password `AIRFLOW_ADMIN_PASSWORD` from `.env`) |
| MinIO console | http://localhost:9001 |
| MLflow | http://localhost:5000 |
| Superset / Grafana | http://localhost:8088 / http://localhost:3000 (user `admin`, passwords from `.env`) |

**Dashboards are code.** Grafana's "MARLEY monitoring" (speed layer health, quality gates, live model accuracy and
drift) is provisioned from `infra/grafana/dashboards/`. Superset's "MARLEY: port traffic and arrivals" (arrivals,
busiest ports, live traffic mix, OLAP cube by weather) is imported on every start from `infra/superset/assets/` by
`infra/superset/bootstrap.py`. Change the files, not only the UI, or the next start resets your edit. Both tools
read PostgreSQL as `marley_bi`, a read-only login (`BI_DB_PASSWORD`).

Run batch jobs by hand: `docker compose exec airflow python -m ingestion.frost_loader --date 2026-12-01` (also `hais_loader`, `ais_raw_to_bronze`, `kystinfo_loader`), then `python -m transform.silver_ais` (also `silver_weather`, `silver_voyages [--full]`, `gold`).

### Batch pipeline (Airflow)

One DAG, `marley_pipeline` (`@daily`), runs the whole chain, one Spark job at a time (16 GB budget):

```
ensure_serving_schema
reference   check_reference -> load_kystinfo (only when ref.ports is empty, or {"reload_reference": true})
bronze      frost_to_bronze, hais_topic_to_bronze (hais.raw), ais_raw_topic_to_bronze (ais.raw) -> lake_maintenance
silver      silver_ais -> silver_voyages; silver_weather                  (Great Expectations gates in every job)
gold        gold_and_publish: arrivals, daily aggregates, OLAP cube, Lambda reconciliation -> PostgreSQL
ml          measure_accuracy (rolling MAE from serving.eta_reconciliation) -> train_model on drift | no_retraining
```

Trigger it with `{"full_rebuild": true}` after a large HAIS backfill or a change to the arrival rules, and with
`{"force": true}` to retrain now. Details: [`pipelines/transform`](pipelines/transform/README.md),
[`pipelines/quality`](pipelines/quality/README.md).

### Training the ETA model

```bash
docker compose --profile batch up -d                          # Kafka, MinIO, Airflow + Spark, MLflow
# Airflow: trigger marley_pipeline (HAIS export or generate_hais.py files in data/landing/hais for real volume)
docker compose exec airflow python -m ml.train                # or trigger marley_pipeline with {"force": true}
```

`ml.train` rebuilds `gold.eta_features`, trains the GBT on older voyages, tests on the newest 20 %, logs everything
to MLflow (http://localhost:5000) and registers `marley-eta`. A version that beats both baselines becomes
`@champion` and is exported to `data/models/marley-eta.json`, which the stream processor (profile `core`) picks up
within a minute. Details: [`ml/README.md`](ml/README.md).

### Tests

- `pytest` inside `services/ais-producer`, `services/api`, `services/stream-processor` and `services/agent`
  (install every `requirements*.txt` there first: they share one image), and `python -m pytest ml/tests`.
- `python -m pytest governance/tests`: every PostgreSQL table has a data contract whose schema matches the DDL.
- `npm ci && npm run build` inside `services/web`: type check and production build.
- **End to end** (core profile up, live AIS flowing): `python -m pytest tests/e2e -v`. It checks that new
  positions reach a WebSocket client within seconds, that the live feed and REST agree, that 10 maps share the
  feed, and that the web app is served with caching and compression.
- CI (`.github/workflows/ci.yml`) runs all of the above except the end-to-end and Spark tests, plus
  `ruff check .` (lint rules in `ruff.toml`).
- `python -m pytest tests` inside `pipelines`: rules, drift and Kystinfo tests need only `pyproj` and `pytest`;
  the decoding, offset and end-to-end Spark tests are skipped unless Spark is installed. Run them all in the
  Airflow image (Delta on local disk, no MinIO or PostgreSQL needed):

  ```bash
  docker compose run --rm --no-deps --entrypoint bash airflow -c "pip install -q pytest && cd /opt/marley/pipelines && python -m pytest tests"
  ```
- Restart and offset test of the speed layer (core profile up, live AIS flowing):
  `bash infra/scripts/restart_test.sh`. It stops Kafka Connect while AIS keeps flowing and restarts the
  broker, then checks that the sink resumes from its committed offsets with no lag and no lost positions.

## Manual setup checklist

| # | What | Where |
|---|---|---|
| 1 | Copy `.env.example` to `.env` and set every `change-me` value; generate the Airflow Fernet key. Each container gets only the variables listed under its `environment:` in `docker-compose.yml`, so a new variable must be added there as well | `.env`, `docker-compose.yml` |
| 2 | Request a Frost client ID and set `FROST_CLIENT_ID` | https://frost.met.no/auth/requestCredentials.html |
| 3 | Live AIS comes from the [Open Waters API](https://openwaters.io/api/) and works with no key. Set `OPENWATERS_USER_AGENT` to name the app and a contact (Open Waters starts refusing unnamed clients in 2027). Get a free personal token (no account, never expires) and set `OPENWATERS_TOKEN`: the producer then runs 2 streams (50 messages/s each) over the whole Norwegian coast, Skagerrak to the Russian border. Without a token it falls back to the approaches to the 5 reference ports (anonymous: 100 sq deg, 20 messages/s per stream). `OPENWATERS_STREAMS` overrides the areas; watch the producer log for the warning that a stream is near its cap | `.env` `OPENWATERS_*` |
| 3b | If port 5432 is already taken by a local PostgreSQL, set `POSTGRES_HOST_PORT` (for example 5433) | `.env` |
| 4 | Choose coastal Frost stations (`--list-stations` helps) and confirm the visibility and wave element IDs | `pipelines/config/frost.yaml` |
| 5 | Get the HAIS export (or run `pipelines/tools/generate_hais.py`), then set its format, delimiter, header and encoding. Kafka Connect streams each file dropped in `data/landing/hais/` into `hais.raw` and moves it to `hais_done/` (`hais_error/` if unreadable). If an older `bronze.hais` built from files exists, delete it once: it now holds raw lines from Kafka | `.env` `HAIS_*`, `data/landing/hais/` |
| 6 | Ports come from the Kystinfo ISPS layer (253 UN/LOCODE ports, 631 facilities). The `marley_pipeline` DAG loads them on its first run (and again with `{"reload_reference": true}`). Then compare the AIS `destination` spellings seen in `serving.vessel_static` with `ref.ports.aliases` and handle the frequent misses (port radius and cluster size are constants in the loader) | `pipelines/ingestion/kystinfo.py`, Airflow |
| 7 | Tune `POSITION_MIN_INTERVAL_S` and the 3-day prune of `serving.ais_positions` once you see the real message rate | `.env`, `services/api/app/housekeeping.py` |
| 8 | Measure memory per profile with `bash infra/scripts/mem_report.sh` (`WATCH=1` keeps peaks; run it during a Spark job) and adjust `mem_limit` and `SPARK_DRIVER_MEMORY` (see [Memory budget](#memory-budget-16-gb)) | `docker-compose.yml`, `.env` |
| 8b | Once the HAIS export format is known, put its column names first in `pipelines/config/hais.yaml` | `pipelines/config/hais.yaml` |
| 9 | Pull the local LLM (`AGENT_MODEL` picks it) | `docker compose exec ollama ollama pull qwen3.5:0.8b` |
| 10 | Security: database roles (`admin`, `engineer`, `analyst`, read-only `marley_bi`) are created by the `db-roles` job of the `bi` profile (`infra/postgres/roles.sql`). Set `BI_DB_PASSWORD`, and give people their own logins in a role (see `governance/README.md`). Create dedicated MinIO access keys instead of the root user | `.env`, MinIO console |
| 11 | Train the first ETA model once Silver has voyages (see [Training the ETA model](#training-the-eta-model)) | Airflow / `ml/README.md` |

## Memory budget (16 GB)

Every container has a `mem_limit`; a profile uses at most the sum of its limits. About 4 GB stays free for
the host, Docker Desktop's VM and a browser, so containers get about 12 GB.

| Profile | Services (limit) | Total |
|---|---|---|
| shared | postgres (1 GB) | 1 GB |
| `core` | kafka (1 GB), kafka-connect (768 MB), ais-producer (256 MB), api + web app + agent (384 MB), stream-processor (256 MB) | 2.7 GB |
| `batch` | kafka (1 GB) and kafka-connect (768 MB), shared with core and counted there; minio (512 MB), airflow + Spark (3.5 GB), mlflow (768 MB) | 4.8 GB (+1.8 GB without core) |
| `bi` | superset (1.5 GB), grafana (256 MB) | 1.8 GB |
| `ai` | ollama (6 GB, a 3-4B model at 4-bit needs about 3 GB) | 6 GB |

- **Live demo** (`core` + `ai`): about 9.7 GB. **Training** (`batch`, plus `core` for live data): about 8.1 GB of
  limits, about 5 GB actually used: it fits Docker Desktop's default 8 GB VM.
- **Measured** (2026-12-06, 8 GB VM, Airflow limit 4.5 GB, Spark heap 2 GB): ETA training took Airflow to 4.3 GB and
  left 1.3 GB free in the VM; twice the VM ran out and Docker Desktop stopped. Hence the 3.5 GB / 1536m budget.
- **Measured** (2026-12-03, `core` + `batch`, live AIS, Silver/Gold jobs running; `infra/scripts/mem_report.sh`):
  airflow peaked at 3.9 GB during a Spark job (so the former 4 GB limit risked an OOM kill), kafka 0.6 GB,
  kafka-connect 0.35 GB, mlflow 0.27 GB, minio 0.2 GB, postgres 0.1 GB, api 0.09 GB, ais-producer 0.03 GB:
  about 5.5 GB in total.
- **Windows / WSL2:** Docker Desktop's VM gets only half the RAM by default (8 GB on a 16 GB laptop). `core` +
  `batch` fit in it; the live demo with the assistant (`ai`) needs more: give the VM 12 GB in
  `%UserProfile%\.wslconfig` (`[wsl2]` then `memory=12GB`) and run `wsl --shutdown`.
- Do not run `ai` and `batch` together: stop one profile (`docker compose --profile ai stop`) before starting the other.
- **Spark** runs in local mode inside the Airflow container, so its whole heap is `SPARK_DRIVER_MEMORY`
  (default 1536m). The Airflow scheduler and webserver take about 1 GB beside it and the Python workers that
  decode AIS stay under 256 MB each (`spark.python.worker.memory`), so the container limit is 3.5 GB. The
  `marley_pipeline` DAG runs one Spark job at a time (`max_active_tasks=1`).
- **Backlogs do not need more memory:** `ais_raw_to_bronze` reads Kafka in chunks of at most 500 000 messages
  (about a day of live AIS) and `silver_ais` processes Bronze in rounds of at most 600 000 rows, each committed
  before the next. After days of downtime a run takes longer, not more memory, and a crash resumes after the
  last commit. One HAIS file is still read as one batch: split very large exports (several million rows) into
  daily files in `data/landing/hais/`.
- **Kafka** and **Connect** heaps are capped at 512 MB (`KAFKA_HEAP_OPTS`).

---

## Architecture (Lambda)

```
SPEED LAYER (real time)
  Open Waters live AIS (WebSocket, NMEA inside) → AIS producer (Python + pyais) → Kafka (KRaft, 1 node)
      → Quix Streams (scores the MLflow champion) → Kafka Connect (JDBC sink) → PostgreSQL

BATCH LAYER (history, quality, training)
  Kystverket HAIS files → Kafka Connect (SpoolDir source) → Kafka hais.raw ┐
  Live AIS → Kafka ais.raw ────────────────────────────────────────────────┼→ Bronze (daily batch read)
  MET Norway Frost API ────────────────────────────────────────────────────┘
      Airflow (one DAG) → Delta Lake on MinIO: Bronze → Silver → Gold
      (Spark jobs, Great Expectations gates at the entry of Silver and Gold, Spark SQL OLAP cube)
      Silver → gold.eta_features → Spark MLlib GBT → MLflow registry (champion exported to Quix)
      Gold aggregates → PostgreSQL

RECONCILIATION (Gold)
  live ETAs (speed layer, serving.eta_predictions_history) + actual arrivals (batch layer, gold.port_arrivals)
      → gold.eta_reconciliation → drift monitoring → retraining

SERVING LAYER (decision support)
  PostgreSQL → FastAPI → React web app (live map + agent chat)
             → assistant (text to query, small local LLM via Ollama)
  PostgreSQL → Superset (BI) + Grafana (monitoring)
```

**PostgreSQL is the only serving store.** It holds live positions, ETA predictions, Gold aggregates, model metrics and Superset metadata.
A rendered diagram (components, flows, layers) is in [`docs/architecture.svg`](docs/architecture.svg).

### Why Lambda, and its limits

- **Why:** MARLEY needs both a large history (months of HAIS voyages to learn arrival times, weather joins, an
  OLAP cube) and a latency of seconds (a vessel's ETA must move with it). Lambda gives each its own path: the
  batch layer recomputes clean history and the model; the speed layer scores live positions with that model.
  Kappa would replay the whole history through the stream for every logic change, and AIS history arrives as
  files, not as an event log with months of retention.
- **Reconciliation:** both paths meet in Gold. `gold.eta_reconciliation` puts each live prediction next to the
  arrival the batch layer detected (`arrived`, `pending`, `no_arrival`); drift monitoring and retraining read it.
  The live stream itself also reaches Gold: `ais.raw` is read into Bronze every day, so live voyages become
  training data.
- **Duplicated logic, contained:** the feature code is written once (`ml/features.py`) and imported by the batch
  training and the live scorer; arrival and cleaning rules live once in `pipelines/transform/rules.py`.
- **Limits:** two code paths to run and monitor; the speed layer's view is approximate until the next batch run
  (arrivals are confirmed daily); Kafka keeps raw topics 7 days, so the batch must run at least weekly; on one
  laptop, Spark runs in local mode, which demonstrates distributed code but not a cluster.

### Medallion layers

| Layer | Content | Quality gate |
|---|---|---|
| **Bronze** | Raw AIS, HAIS files and Frost responses, append-only | Schema and completeness checks |
| **Silver** | Clean, deduplicated positions; reconstructed voyages with actual arrival | Valid MMSI, coordinates, speed and timestamps |
| **Gold** | ETA feature table, port arrival aggregates, OLAP cube (port × vessel type × time × weather), Lambda reconciliation of live ETAs | Join coverage, feature ranges, reconciliation status |

Failed batches are quarantined and shown on the quality dashboard.

---

## Tech stack

| Concern | Tool | Note |
|---|---|---|
| Live AIS ingestion | Python + `websockets` + `pyais` | Open Waters JSON WebSocket carrying NMEA, so no NiFi |
| Streaming backbone | Apache Kafka, single node, KRaft | |
| Stream processing | Quix Streams | Pure Python, low memory |
| Ingestion connectors | Kafka Connect: **SpoolDir source** (HAIS files → `hais.raw`) and **JDBC sink** (topics → PostgreSQL) | Built into the Kafka image, no extra service |
| Storage | Delta Lake on MinIO | Medallion layers |
| Batch / OLAP | Spark **local mode** via `spark-submit`, Spark SQL | Scripts, not notebooks |
| Data quality | Great Expectations | Gates between layers |
| Orchestration | Apache Airflow | Batch loaders and retraining |
| ML | Spark MLlib `GBTRegressor` | |
| ML lifecycle | MLflow tracking and registry | |
| Serving DB | PostgreSQL | Single store |
| API | FastAPI | Single API |
| Web app | React + TypeScript + MapLibre | Map and chat views only |
| BI / monitoring | Apache Superset, Grafana | Query PostgreSQL directly |
| AI assistant | Rules + Ollama (sub-1B local LLM) | Text to query, templated answers |
| Catalogue | YAML data contracts in Git, rendered to [`governance/CATALOG.md`](governance/CATALOG.md) | No OpenMetadata or DataHub |

### Docker Compose profiles

| Profile | Services |
|---|---|
| `core` | Kafka + AIS producer, Quix Streams, Kafka Connect, PostgreSQL, FastAPI + React (served by the API) |
| `batch` | Kafka + Kafka Connect (HAIS files), MinIO (Delta Lake), Spark (`local[2]`), Airflow, MLflow |
| `bi` | Superset, Grafana (plus the one-shot `db-roles` job) |
| `ai` | Ollama + agent |

- **Live demo:** `core` + `ai`
- **Training:** `batch`

---

## Data sources

| Source | Provider | Content | Mode | Use |
|---|---|---|---|---|
| Live AIS | [Open Waters API](https://openwaters.io/api/) (Norwegian data from Kystverket via BarentsWatch, NLOD 2.0) | Position, speed, course, static data, declared destination and ETA | Stream (WebSocket) | Live features and scoring |
| Historical AIS (HAIS) | Kystverket (or `pipelines/tools/generate_hais.py`) | Archived AIS messages | Files streamed by Kafka Connect, then batch | Voyages and training labels |
| Weather | MET Norway Frost API | Wind, waves, visibility, precipitation by station | Batch | Weather features along the route |
| Ports, fairways, anchorages | Kystverket [Kystinfo](https://kystinfo.no/) (NLOD 2.0), GeoJSON in `pipelines/reference/kystinfo/` | ISPS port facilities, main and secondary fairways, anchorage areas (EPSG:3575, reprojected to WGS 84 on load) | Static | Destination and arrival detection, distance along the fairway, anchored vs arrived |

⚠️ **Open points, to close in Sprint 1:** the Frost client ID and access terms, and the exact HAIS export format.

**Live AIS licences:** Open Waters merges several feeds and tags each message with its `source` and `license`. In Norway most data is Kystverket's (via BarentsWatch, NLOD 2.0), with some community stations (CC0) and aisstream.io. `ais.raw` and `bronze.ais_raw` keep these fields (plus `station`), so Silver can filter by licence and Open Waters is credited as the source.

---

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

---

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

---

## Web app and agent

| Component | Spec |
|---|---|
| Map view | Vessels under way, their track and destination, and the predicted ETA next to the AIS ETA |
| Chat view | Plain-language questions; answers cite the data used and say when data is missing |
| Assistant | Text to query behind FastAPI: rules first, a sub-1B local LLM through Ollama when needed |
| Agent tools | (1) vessel status, (2) ETA prediction and its factors, (3) arrivals for a port, (4) weather on route |

---

## Governance, security and GDPR

- **Catalogue:** one YAML data contract per table (owner, source, schema, refresh rate, lineage) in
  [`governance/contracts`](governance/README.md), checked against the database schema in CI and rendered as a
  browsable catalogue with a lineage graph: [`governance/CATALOG.md`](governance/CATALOG.md). Use Delta time travel for audit.
- **Security:** secrets live in env files kept out of Git. Roles are `admin`, `engineer` and `analyst` (read-only Gold and dashboards). All services bind to `localhost`.
- **GDPR:** collect no crew data. Leisure vessels are excluded from Gold. Retention is enforced in code: a weekly
  purge deletes Bronze, Silver and quarantine rows older than 365 days (`transform.maintenance`), the API prunes
  live tables. The processing register (purpose, retention, legal basis) and source licences are in
  [`governance/gdpr/register.md`](governance/gdpr/register.md).

## Data volume

| Flow | Volume | Source of the figure |
|---|---|---|
| Live AIS (`ais.raw`) | ~25 MB a day in Kafka (zstd), up to 2 x 50 messages/s with a token | `infra/kafka/create-topics.sh`, producer caps |
| Live coverage | ~740 vessels moving on the Norwegian coast at once (snapshot 2026-12-03) | `services/ais-producer` config |
| HAIS history | Estimate: ~740 moving vessels x one report every 10-30 s = 2-6 M rows a day for the coast; exports are split into daily files | Coverage snapshot x AIS reporting rates |
| Synthetic HAIS | ~900 rows per vessel per day: 100 vessels x 14 days = 1.2 M rows (~140 MB); 1 000 x 30 = 26 M rows (~3 GB) | `pipelines/tools/generate_hais.py` |

A month of coastal AIS is tens of millions of rows: too much for one pandas process in 16 GB, which is why the
batch layer is written in Spark (local mode here, unchanged code on a cluster) and processes backlogs in bounded
rounds (500 000 messages per Kafka chunk, 600 000 rows per Silver round).

## Deliverables

| Deliverable | Where |
|---|---|
| Technical report | [`docs/report.md`](docs/report.md) (exported to `docs/MARLEY-report.docx`) |
| Presentation slides | [`docs/slides.md`](docs/slides.md) (exported to `docs/MARLEY-slides.pptx`) |
| Live demo script | [`docs/demo.md`](docs/demo.md) |
| Proposal sheet (1 page) | [`docs/proposal.md`](docs/proposal.md) |
| Individual contribution sheet | [`docs/contributions.md`](docs/contributions.md) |
| Architecture diagram | [`docs/architecture.svg`](docs/architecture.svg) |

## Non-functional requirements

- **Reliability:** stream processing resumes from Kafka offsets after a restart without data loss.
- **Reproducibility:** one command per profile, pinned versions, and MLflow records the data version and parameters.
- **Maintainability:** typed Python and TypeScript, tests on transformations and the API, and a README per service.
- **Coverage:** with a token, live AIS covers the Norwegian coast out to roughly 50-100 km (`OPENWATERS_STREAMS`), within Open Waters rate limits; without one, only the reference-port approaches. Kystverket's open data (the main source) excludes fishing vessels under 15 m and leisure craft under 45 m. ETA is scored for vessels bound to the reference ports.
- **Latency:** a new AIS position updates the map and ETA within seconds. Measured 2026-12-03 on the live feed: median
  1.5 s from the producer receiving a position to the browser (`tests/e2e`, budget 10 s).

---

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

---

## Acceptance criteria (definition of done)

- [ ] Live AIS from Open Waters flows through Kafka to the map without manual action
- [ ] Bronze, Silver and Gold tables exist, are documented and pass their quality gates
- [ ] The ETA model beats both baselines on the time-based test set
- [ ] Live ETAs are served and checked against actual arrivals
- [ ] Airflow runs the batch pipelines and retraining; MLflow holds the registered model
- [ ] Superset and Grafana answer the business and monitoring questions
- [ ] The agent answers from real data and admits when data is missing
- [ ] The full stack starts on a 16 GB laptop with documented commands
