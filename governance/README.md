# Governance: catalogue, security, GDPR

| What | Where | Kept true by |
|---|---|---|
| **Catalogue:** one YAML data contract per table (owner, source, location, refresh, licence, personal data, retention, lineage, schema, quality gates), rendered as a browsable catalogue with a lineage graph | [`contracts/`](contracts/), [`CATALOG.md`](CATALOG.md) (`python governance/catalog.py`) | [`tests/test_contracts.py`](tests/test_contracts.py) in CI: every PostgreSQL table has a contract, PostgreSQL schemas match `infra/postgres/init` column for column, lineage only names catalogued tables |
| **GDPR:** record of processing (purpose, legal basis, retention, measures) and source licences | [`gdpr/register.md`](gdpr/register.md) | Review when a source, table or retention rule changes |
| **Roles:** `admin`, `engineer`, `analyst`, and the read-only `marley_bi` login for Superset and Grafana | [`infra/postgres/roles.sql`](../infra/postgres/roles.sql), applied by the `db-roles` job (bi profile) | Idempotent; rerun on every `--profile bi up` |
| **Retention** | Weekly purge of Bronze, Silver and quarantine rows older than 365 days ([`transform/maintenance.py`](../pipelines/transform/maintenance.py)); API housekeeping for live tables | `marley_pipeline` DAG, Sundays |
| **Quality gates** | [`pipelines/quality`](../pipelines/quality/README.md) | Results in `serving.dq_*`, Grafana "MARLEY monitoring" |
| **Audit** | Delta time travel on Bronze, Silver, Gold | `DESCRIBE HISTORY delta.\`s3a://lakehouse/...\`` |

## Contracts

28 contracts cover the medallion tables (`bronze_*`, `silver_*`, `gold_*`), the speed-layer and monitoring tables in
PostgreSQL (`serving_*`) and the Kystinfo reference data (`ref_*`). A Gold table published to PostgreSQL names its
copy in `published_to` (`gold.port_arrivals` -> `serving.port_arrivals`), so the copy needs no contract of its own.

Adding or changing a table: copy [`contracts/_template.yaml`](contracts/_template.yaml) to `<layer>_<table>.yaml`
(or edit the existing one) in the same change as the code or SQL, then run:

```bash
python governance/catalog.py           # regenerate CATALOG.md
python -m pytest governance/tests      # needs pytest and PyYAML
```

The ETA feature table (`gold.eta_features`, owner `ml`) is rebuilt by each training run; the stream processor writes
`serving.eta_predictions` and `serving.eta_predictions_history` through the `eta.predictions` topic.

## Roles

| Role | Rights | Used by |
|---|---|---|
| `admin` (`POSTGRES_USER`) | Owns every table | Pipelines, Kafka Connect, the API |
| `engineer` | `SELECT` on every `serving` and `ref` table, including tables created later | Monitoring, debugging |
| `analyst` | `SELECT` on Gold aggregates (`port_arrivals`, `port_arrivals_daily`, `arrival_cube`, `weather_latest`) and `ref` | Dashboards only |
| `marley_bi` (login) | `engineer`, read-only sessions, 10 connections, 60 s statement timeout | Superset, Grafana |

Give a person their own login: `CREATE ROLE alice LOGIN PASSWORD '...' IN ROLE analyst;`. MinIO: create access keys
per service in the console (http://localhost:9001) instead of sharing the root user.
