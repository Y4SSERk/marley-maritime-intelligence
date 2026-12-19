# Individual contribution sheet: MARLEY

> **To complete and sign by each member before submission.** This sheet is pre-filled from the role split in the
> requirements specification (section 13, "Team roles"). The Git history cannot attribute the work: every commit
> was pushed from one account. Each member should correct their own row, add what they actually did and sign.

**Team:** Yasser Khattach, Zineb El Ayachi, Omar Haddout. **Supervisor:** Ayoub Esswidi. **Programme:** 5 AIDS, 2026.

## Role split (CDC section 2)

| CDC role | Lead | Support |
|---|---|---|
| Ingestion, lakehouse and quality | Yasser Khattach | Zineb El Ayachi, Omar Haddout |
| Analytics and ML | Zineb El Ayachi | Yasser Khattach |
| Orchestration, visualisation and governance | Omar Haddout (visualisation, governance); Yasser Khattach (Airflow DAG, per the specification) | Zineb El Ayachi |

## Contributions per member

### Yasser Khattach: solution architect, data engineering

| Area | Deliverables in the repository |
|---|---|
| Architecture, Docker Compose, repository layout | `docker-compose.yml`, `infra/`, memory budget |
| Live ingestion | `services/ais-producer`, Kafka topics (`infra/kafka`), Kafka Connect sinks and HAIS source |
| Batch ingestion | `pipelines/ingestion` (Frost, HAIS topic, raw AIS topic, Kystinfo), `pipelines/tools/generate_hais.py` |
| Medallion layers | `pipelines/transform` (Silver, Gold, OLAP cube, reconciliation, maintenance) |
| Data quality | `pipelines/quality` (Great Expectations suites and gates, quarantine) |
| Orchestration | `pipelines/dags/marley_pipeline.py` |

### Zineb El Ayachi: machine learning and AI agent

| Area | Deliverables in the repository |
|---|---|
| Labels, features, weather join | `ml/dataset.py`, `ml/features.py` |
| ETA model, baselines, evaluation | `ml/train.py`, `ml/evaluate.py`, `ml/model.py` |
| MLflow registry, live scoring, drift | `ml/pyfunc.py`, `services/stream-processor`, `pipelines/monitoring` |
| AI agent and its tools | `services/agent` |

### Omar Haddout: application, BI and governance

| Area | Deliverables in the repository |
|---|---|
| API and web app | `services/api`, `services/web` |
| Dashboards | `infra/superset`, `infra/grafana` |
| Catalogue, security, GDPR | `governance/` (contracts, `CATALOG.md`, GDPR register), `infra/postgres/roles.sql` |
| Tests, documentation, report, demo | `tests/e2e`, `docs/` |

## Shared work

All three: medallion design reviews, the OLAP cube, the ETA model evaluation, the final report, slides and demo.

## Signatures

| Member | I confirm this sheet reflects my contribution | Date |
|---|---|---|
| Yasser Khattach | | |
| Zineb El Ayachi | | |
| Omar Haddout | | |
