# MARLEY

[![CI](https://github.com/Y4SSERk/marley-maritime-intelligence/actions/workflows/ci.yml/badge.svg)](https://github.com/Y4SSERk/marley-maritime-intelligence/actions/workflows/ci.yml)
[![License](https://img.shields.io/github/license/Y4SSERk/marley-maritime-intelligence)](LICENSE)

**Weather- and traffic-aware vessel ETA prediction in Norwegian waters.**

MARLEY predicts the minutes remaining until a vessel under way reaches its destination Norwegian port. It combines live AIS positions, historical voyages and weather into **one explainable ETA model**, served live on a map and through an AI agent.

**Why:** the ETA broadcast in AIS is typed by the crew. It is often stale and ignores weather and congestion. MARLEY gives an estimate that updates as the vessel moves.

| Doc | What's in it |
|---|---|
| [`docs/architecture.md`](docs/architecture.md) | Lambda architecture, medallion layers, data sources, governance ([diagram](docs/architecture.svg)) |
| [`docs/operations.md`](docs/operations.md) | Setup checklist, 16 GB memory budget, Docker footprint, data volumes |
| [`docs/requirements.md`](docs/requirements.md) | Constraints, functional and non-functional requirements, model spec, acceptance criteria |
| [`docs/demo.md`](docs/demo.md) | Live demo script |
| [`docs/proposal.md`](docs/proposal.md) · [`docs/contributions.md`](docs/contributions.md) | Proposal sheet, individual contribution sheet |

---

## Results

Champion `marley-eta` v6, trained on the real lake (927 voyages; 11 796 training rows, test set = the newest 20 % of
voyages, 3 695 rows). Errors are in minutes until arrival at the destination port.

| Metric | Model | Distance / speed baseline |
|---|---|---|
| MAE, whole test set | **62.0** | 77.7 (model 20 % better) |
| RMSE | 120.4 | |
| MAE within 10 nm of the port | 60.5 | |
| MAE in calm / moderate wind | 70.6 / 155.1 | |

What limits it: most of the remaining error near the port is vessels waiting (at an anchorage or a terminal within
3 nm) before they berth, and round trips, mostly ferries, whose departure and arrival port are the same. On clean
port-to-port approaches the 0-10 nm error was about 14 minutes (analysis of v4). The next step is labelling the arrival at the port-area
entry instead of at the berth.

The crew-declared AIS ETA is the second baseline. Many crews never update it, so ETAs already in the past or weeks
ahead are now dropped as not being forecasts (`AIS_ETA_RANGE_MIN` in `ml/dataset.py`); its MAE is re-measured at the
next training run. Every run also logs the median and 90th percentile error to MLflow.

## Repository layout

```
docker-compose.yml          one stack, four profiles: core | batch | bi | ai
pyproject.toml, uv.lock     uv workspace of the Python services (one lock, one image), dev tools, ruff config
.env.example                every setting and secret (copy to .env)
infra/                      configuration for off-the-shelf services
  postgres/init/            databases + serving schema (serving.*, ref.*)
  kafka/                    one image for broker + Connect: topics, connect.properties, connectors/*.json
  airflow/                  Airflow + Spark + MLflow image (also runs the mlflow service)
  minio/ mlflow/ superset/ grafana/ scripts/
services/
  Dockerfile                one image for every Python service (api, ais-producer, ...)
  ais-producer/             live AIS: Open Waters WebSocket -> Kafka (ais.raw, ais.positions, ais.static)
  api/                      FastAPI: vessels, ETA, ports, weather, /ws/live (shared live feed), /agent/chat;
                            also serves the web app build
  stream-processor/         Quix Streams: live ETA + factors from the champion model -> eta.predictions
  agent/                    Text-to-query assistant over the API, small local LLM through Ollama (runs in the api)
  web/                      React + TypeScript + MapLibre: live map and agent chat (see its README)
pipelines/
  ingestion/                Bronze loaders: Frost, HAIS topic (fed by Kafka Connect), raw AIS topic, Kystinfo reference
  transform/                Silver (positions, static, weather, voyages + arrivals), Gold, Spark SQL OLAP cube
  quality/                  Great Expectations gates between layers, quarantine, results in serving.dq_*
  monitoring/               live ETA accuracy vs actual arrivals, retraining decision
  dags/                     marley_pipeline (daily): reference -> bronze -> silver -> gold -> ml, in one DAG
  tools/                    generate_hais.py: realistic synthetic HAIS files, so the batch chain runs without the export
  pyproject.toml, uv.lock   the Airflow image's environment: Airflow's tested constraints + Spark, MLflow, GE
  config/                   frost.yaml (stations, elements), hais.yaml (HAIS CSV column mapping)
  reference/kystinfo/       Kystverket GeoJSON: ISPS port facilities, fairways, anchorages (see its README)
  tests/                    unit tests + an end-to-end Spark test on synthetic AIS
ml/                         ETA features (shared by training and live scoring), Gold feature table, GBT training,
                            baselines, evaluation, MLflow registry, export for live scoring
governance/                 28 data contracts (checked against the DB schema), generated catalogue (CATALOG.md),
                            GDPR register, roles
tests/e2e/                  end-to-end tests against the running stack (live feed latency, REST, web app)
docs/                       architecture, operations, requirements, demo script, proposal, contributions
Makefile                    common commands (`make` lists them)
.github/                    CI (lint, types, unit + Spark tests, web build, Compose) and Dependabot
data/landing/hais/          drop HAIS export files here; Kafka Connect streams them and moves them to hais_done/
```

## Quick start

Needs Docker, GNU make and [uv](https://docs.astral.sh/uv/) (0.14). Commands go through the [`Makefile`](Makefile)
(`make` lists them; each target is a one-line `docker compose` or `uv run` call you can also run by hand). First go
through the [setup checklist](docs/operations.md#manual-setup-checklist).

```bash
make env          # copy .env.example to .env, then fill in the change-me values
make core         # live AIS -> Kafka -> PostgreSQL -> API + web app
make batch        # MinIO, Airflow (+ Spark local), MLflow
make bi           # Superset, Grafana (dashboards provisioned)
make ai           # Ollama; then once: make pull-model
```

Profiles are sized for a 16 GB laptop: live demo = `core` + `ai`, training = `batch`; don't run `ai` and `batch`
together (see the [memory budget](docs/operations.md#memory-budget-16-gb)).

**No HAIS export yet?** `make hais` generates a realistic sample (vessels sailing between 11 Norwegian ports). Then
trigger the `marley_pipeline` DAG in Airflow: Kafka Connect streams the files into `hais.raw`, and the DAG takes them
through Bronze, Silver, Gold and training.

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
make batch        # Kafka, MinIO, Airflow + Spark, MLflow; load data with the DAG first (HAIS export or make hais)
make train        # or trigger marley_pipeline with {"force": true}
```

`ml.train` rebuilds `gold.eta_features`, trains the GBT on older voyages, tests on the newest 20 %, logs everything
to MLflow (http://localhost:5000) and registers `marley-eta`. A version that beats both baselines becomes
`@champion` and is exported to `data/models/marley-eta.json`, which the stream processor (profile `core`) picks up
within a minute. Details: [`ml/README.md`](ml/README.md).

### Tests

```bash
make install      # .venv with every service and the dev tools, from uv.lock
make lint         # ruff lint + format check (rules in pyproject.toml); make format fixes
make typecheck    # mypy on the services and the ML package
make test         # unit tests of every package + data contracts vs the DDL, with coverage (fails under 80 %)
make web-test     # web app unit tests (Vitest) with coverage (fails under 85 % of lines)
make web          # type check and production build of the web app
make test-spark   # every pipeline test, Spark included, inside the Airflow image (no MinIO or PostgreSQL needed)
make test-e2e     # against the running core profile: live feed latency, REST vs feed, 10 maps, web caching
make restart-test # stops Kafka Connect and restarts the broker; checks the sink resumes with no lost positions
```

**Dependencies** are locked with uv: `uv.lock` for the services (the `marley/app` image) and `pipelines/uv.lock` for
the Airflow image, which keeps Airflow on its tested constraints. After changing a `pyproject.toml`, run `make lock`;
CI fails when a lockfile is out of date.

CI (`.github/workflows/ci.yml`) runs `lint`, `typecheck`, `test` (with coverage), the web tests and build, the Spark
pipeline tests on a real Spark (Delta Lake on local disk), and validates the Compose file for every profile. Dependabot batches dependency updates monthly.

### Security

The stack is built for a laptop: every port is bound to `127.0.0.1`, and every secret comes from `.env` (never
committed). The API serves public AIS data, so reads need no login. The assistant, the one costly endpoint, is
rate-limited per client (`AGENT_RATE_PER_MIN`, `AGENT_BURST`) and answers at most `AGENT_MAX_CONCURRENT` questions at
once; every response carries `nosniff`, `DENY` framing and a strict referrer policy. To expose it beyond localhost,
put it behind a reverse proxy with TLS, and set `API_CORS_ORIGINS` to the public origin.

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
| Python packaging | uv: workspace, lockfiles, `uv_build` | One lock per image; Airflow's constraints are part of `pipelines/uv.lock` |
| Quality tooling | ruff (lint + format), mypy, pytest, GitHub Actions, Dependabot | Same `make` targets locally and in CI |

### Docker Compose profiles

| Profile | Services |
|---|---|
| `core` | Kafka + AIS producer, Quix Streams, Kafka Connect, PostgreSQL, FastAPI + React (served by the API) |
| `batch` | Kafka + Kafka Connect (HAIS files), MinIO (Delta Lake), Spark (`local[2]`), Airflow, MLflow |
| `bi` | Superset, Grafana (plus the one-shot `db-roles` job) |
| `ai` | Ollama + agent |
