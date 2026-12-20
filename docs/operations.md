# Operations

Setup checklist, memory budget, Docker footprint and data volumes. Start with the [README](../README.md).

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
| 8 | Measure memory per profile with `make mem` (`WATCH=1` keeps peaks; run it during a Spark job) and adjust `mem_limit` and `SPARK_DRIVER_MEMORY` (see [Memory budget](#memory-budget-16-gb)) | `docker-compose.yml`, `.env` |
| 8b | Once the HAIS export format is known, put its column names first in `pipelines/config/hais.yaml` | `pipelines/config/hais.yaml` |
| 9 | Pull the local LLM (`AGENT_MODEL` picks it) | `make pull-model` |
| 10 | Security: database roles (`admin`, `engineer`, `analyst`, read-only `marley_bi`) are created by the `db-roles` job of the `bi` profile (`infra/postgres/roles.sql`). Set `BI_DB_PASSWORD`, and give people their own logins in a role (see `governance/README.md`). Create dedicated MinIO access keys instead of the root user | `.env`, MinIO console |
| 11 | Train the first ETA model once Silver has voyages (see [Training the ETA model](../README.md#training-the-eta-model)) | Airflow / `ml/README.md` |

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

## Docker footprint

The stack uses 8 images, and the 3 built here are each shared by several services
(`marley/kafka`, `marley/app`, `marley/airflow`; see the header of `docker-compose.yml`). Python dependencies are
installed by uv from the lockfiles in their own layer, so a rebuild reinstalls them only when a `uv.lock` changes.
The app image ships only its virtualenv (375 MB); the Airflow image is 2.7 GB, most of it Airflow, Spark and the
JRE. Docker Desktop's VM needs real headroom on the Windows host during builds: with under ~4 GB of free commit
memory (RAM + page file) the VM can crash mid-build. Container logs are capped at 30 MB each, and
telemetry and update checks are off. Kafka compresses with zstd and every topic rolls segments every few hours, so
retention really frees disk.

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
