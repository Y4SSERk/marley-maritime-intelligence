# Team contribution sheet: MARLEY

> **To sign by the team before submission.** MARLEY was built as collective work: we planned the sprints, took the
> decisions and share the responsibility for the whole result together. Every commit was
> pushed from one account, so the Git history does not show how the work was shared.

**Team:** Yasser Khattach, Zineb El Ayachi, Omar Haddout. **Supervisor:** Ayoub Esswidi. **Programme:** 5 AIDS, 2026.

## Work done by the team

The work is grouped by workstream to keep it readable.

### Data platform

| Area | Deliverables in the repository |
|---|---|
| Architecture, Docker Compose, repository layout | `docker-compose.yml`, `infra/`, memory budget |
| Live ingestion | `services/ais-producer`, Kafka topics (`infra/kafka`), Kafka Connect sinks and HAIS source |
| Batch ingestion | `pipelines/ingestion` (Frost, HAIS topic, raw AIS topic, Kystinfo), `pipelines/tools/generate_hais.py` |
| Medallion layers | `pipelines/transform` (Silver, Gold, OLAP cube, reconciliation, maintenance) |
| Data quality | `pipelines/quality` (Great Expectations suites and gates, quarantine) |
| Orchestration | `pipelines/dags/marley_pipeline.py` |

### Machine learning and AI agent

| Area | Deliverables in the repository |
|---|---|
| Labels, features, weather join | `ml/dataset.py`, `ml/features.py` |
| ETA model, baselines, evaluation | `ml/train.py`, `ml/evaluate.py`, `ml/model.py` |
| MLflow registry, live scoring, drift | `ml/pyfunc.py`, `services/stream-processor`, `pipelines/monitoring` |
| AI agent and its tools | `services/agent` |

### Application, BI and governance

| Area | Deliverables in the repository |
|---|---|
| API and web app | `services/api`, `services/web` |
| Dashboards | `infra/superset`, `infra/grafana` |
| Catalogue, security, GDPR | `governance/` (contracts, `CATALOG.md`, GDPR register), `infra/postgres/roles.sql` |
| Tests, documentation, report, demo | `tests/e2e`, `docs/` |

## Signatures

| Member | I confirm this sheet reflects our collective work | Date |
|---|---|---|
| Yasser Khattach | | |
| Zineb El Ayachi | | |
| Omar Haddout | | |
