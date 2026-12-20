# Common commands. `make` alone lists them. Needs GNU make (macOS/Linux/WSL; on Windows: `winget install ezwinports.make`)
# and uv (https://docs.astral.sh/uv/). Python dependencies: uv.lock (services) and pipelines/uv.lock (Airflow + Spark).

COMPOSE     := docker compose
AGENT_MODEL ?= qwen3.5:0.8b
SERVICES    := services/api services/ais-producer services/stream-processor services/agent
RUN         := uv run --all-packages --locked
MYPY        := $(RUN) mypy --ignore-missing-imports

.DEFAULT_GOAL := help
.PHONY: help env core batch bi ai down pull-model hais train install lock lint format typecheck test test-spark test-e2e web \
        catalog mem restart-test

help: ## List the commands
	@grep -E '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

# ---------------------------------------------------------------- Stack

env: ## Create .env from .env.example (then fill in the change-me values)
	@test -f .env && echo ".env already exists" || cp .env.example .env

core: ## Start the live stack: AIS -> Kafka -> PostgreSQL -> API + web app
	$(COMPOSE) --profile core up -d --build

batch: ## Start MinIO, Airflow (+ Spark local) and MLflow
	$(COMPOSE) --profile batch up -d --build

bi: ## Start Superset and Grafana
	$(COMPOSE) --profile bi up -d --build

ai: ## Start Ollama (run `make pull-model` once)
	$(COMPOSE) --profile ai up -d

down: ## Stop every profile
	$(COMPOSE) --profile core --profile batch --profile bi --profile ai down

pull-model: ## Pull the assistant's LLM into Ollama (AGENT_MODEL=...)
	$(COMPOSE) exec ollama ollama pull $(AGENT_MODEL)

hais: ## Generate synthetic HAIS files (~1.2 M rows) for the batch pipeline
	$(COMPOSE) exec airflow python /opt/marley/pipelines/tools/generate_hais.py --vessels 100 --days 14

train: ## Train the ETA model now (batch profile up)
	$(COMPOSE) exec airflow python -m ml.train

# ---------------------------------------------------------------- Development

install: ## Create .venv with every service and the dev tools, exactly as uv.lock says
	uv sync --all-packages --locked

lock: ## Re-resolve both lockfiles after a pyproject.toml change (Airflow stays on its tested constraints)
	uv lock
	cd pipelines && uv lock && for pass in 1 2; do \
	  uv run --no-project python ../infra/scripts/airflow_constraints.py && uv lock; done

lint: ## Lint and check formatting of every Python package
	$(RUN) ruff check .
	$(RUN) ruff format --check .

format: ## Format every Python package and apply safe lint fixes
	$(RUN) ruff format .
	$(RUN) ruff check --fix .

typecheck: ## Type check the services and the ML package (mypy)
	cd services/api && $(MYPY) app
	cd services/agent && $(MYPY) marley_agent
	cd services/ais-producer && $(MYPY) src
	cd services/stream-processor && MYPYPATH=../..:../../pipelines $(MYPY) src
	$(MYPY) ml

test: ## Unit tests and data contracts (Spark tests skip without Spark)
	@set -e; for d in $(SERVICES); do echo "== $$d"; $(RUN) pytest -q $$d; done
	$(RUN) pytest -q -p no:asyncio ml/tests governance/tests
	$(RUN) pytest -q -p no:asyncio pipelines

test-spark: ## Every pipeline test, Spark included, in the Airflow image
	$(COMPOSE) run --rm --no-deps --entrypoint bash airflow -c "cd /opt/marley/pipelines && uv run --frozen pytest -q"

test-e2e: ## End-to-end tests against the running core profile
	$(RUN) pytest tests/e2e -v

web: ## Type check and build the web app
	cd services/web && npm ci --no-audit --no-fund && npm run build

catalog: ## Regenerate governance/CATALOG.md from the data contracts
	$(RUN) python governance/catalog.py

mem: ## Memory per container (WATCH=1 keeps peaks)
	bash infra/scripts/mem_report.sh

restart-test: ## Restart and offset test of the speed layer (core profile up, live AIS)
	bash infra/scripts/restart_test.sh
