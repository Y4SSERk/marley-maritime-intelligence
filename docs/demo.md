# Demo script (final presentation, ~15 minutes)

Walks through every acceptance criterion in the order the data flows. Each step says what to show and what
proves it. Run the preparation the day before: the first `up` builds images and Superset takes a few minutes.

## Preparation

```bash
cp .env.example .env                                    # fill in every change-me value
docker compose --profile core up -d --build              # live AIS -> Kafka -> PostgreSQL -> API + web app
docker compose --profile batch up -d                     # MinIO, Airflow + Spark, MLflow (the day before)
docker compose exec airflow python /opt/marley/pipelines/tools/generate_hais.py   # if no HAIS export: sample history
# Airflow: trigger marley_pipeline (reference -> bronze -> silver -> gold -> ml)
docker compose exec airflow python -m ml.train           # first model: must end with "is now @champion"
ls data/models/marley-eta.json                           # the stream processor scores live within a minute
docker compose --profile batch stop && docker compose --profile bi up -d    # 16 GB: batch and ai never together
docker compose --profile ai up -d && docker compose exec ollama ollama pull qwen3.5:0.8b   # AGENT_MODEL in .env
python -m pytest tests/e2e -v                            # green before going on stage
```

Open tabs: web app http://localhost:8000, Grafana http://localhost:3000 (dashboard "MARLEY monitoring"),
Superset http://localhost:8088 (dashboard "MARLEY: port traffic and arrivals"), Airflow http://localhost:8080,
MLflow http://localhost:5000.

## 1. The problem (1 min)

On the map, click a cargo ship under way: the **AIS ETA** is what the crew typed, often hours off or already in the
past. MARLEY's ETA sits next to it.

## 2. Live AIS flows to the map without manual action (2 min)

- Web app header: the green **Live** dot, the vessel count and "under way". Wait a few seconds: arrows move.
- Legend: tick **Traffic density (24 h)**. The heatmap shows the shipping lanes (distinct vessels per ~2 km cell);
  zoom in on a port approach to see the fjord routes.
- Grafana, speed layer row: **Last position written** stays under a few seconds; **Positions per minute** is steady.
- Say how it works: Open Waters WebSocket -> Python producer -> Kafka -> Kafka Connect -> PostgreSQL -> one shared
  poll in the API -> WebSocket to every browser. Median 1.5 s from receipt to the screen (measured by `tests/e2e`).
- Optional resilience proof: `bash infra/scripts/restart_test.sh` (Connect and Kafka restart, no lost positions).

## 3. Live ETA served and explained (2 min, FR-06, FR-07, FR-11)

- Search a vessel bound for a reference port (e.g. Bergen). Show: MARLEY ETA vs AIS ETA and their gap, the **main
  factors** bars, model name and version, the track and the dashed line to the destination.
- Grafana: **ETA coverage** and **Predictions per 10 minutes**.

## 4. Medallion layers with quality gates (2 min)

- Kafka Connect (http://localhost:8083/connectors): `hais-files-source` streams the HAIS files of `data/landing/hais`
  into `hais.raw` (they move to `hais_done/`); the `pg-sink-*` connectors feed PostgreSQL.
- Airflow: the single `marley_pipeline` DAG, task groups `reference` -> `bronze` -> `silver` -> `gold` -> `ml`.
- Grafana, quality row: **Gate pass rate**, **Latest gate run per table**, **Failed expectations** (warnings such as
  join coverage do not block a batch; a critical failure quarantines it).
- Catalogue: open `governance/CATALOG.md` (index, lineage graph, schema per table), generated from the contracts in
  `governance/contracts/`. CI checks the contracts against the database schema.

## 5. The model beats both baselines (2 min, FR-05)

MLflow (experiment `marley-eta`): the latest run's `test_mae_min` next to `baseline_dist_speed_mae_min` and
`baseline_ais_eta_mae_min`, the `mae_*` breakdown by distance band and weather, `evaluation.json` and
`feature_importance.json`. Models tab: `marley-eta` with the `@champion` alias. Mention the time-based split (test =
newest 20 % of voyages) and that the Delta versions of the training data are logged.
Start MLflow for this step only if memory allows (`docker compose --profile batch up -d mlflow minio`), or show
screenshots taken during preparation.

## 6. Live accuracy and drift (1 min, FR-10)

Grafana, model row: rolling MAE against the registered test MAE; **Drift** turns red above the tolerance, and
`marley_pipeline` retrains.
Lambda reconciliation: `SELECT status, count(*), round(avg(abs(error_min))) FROM serving.eta_reconciliation GROUP BY 1`
shows live ETAs (speed layer) matched to the arrivals the batch layer detected.

## 7. Business questions in Superset (2 min, FR-08)

Dashboard "MARLEY: port traffic and arrivals": arrivals per day by vessel type, busiest ports, live traffic mix, and
the **OLAP cube** charts (voyage time by weather, port x weather pivot). Mention that the dashboards are code
(`infra/superset/assets`) and read through a read-only login.

## 8. The agent answers from real data and admits missing data (2 min, FR-09)

Web app, Agent tab:
1. "Which vessels are expected in Bergen in the next 24 hours?" (port arrivals tool)
2. From the map, a vessel's **Ask the agent about this vessel** (vessel status + ETA factors tools)
3. "What is the weather on its route?" (weather tool)
4. Ask about an MMSI that does not exist: the agent says it has no data instead of inventing an answer.

## 9. Lean and governed (1 min)

- `bash infra/scripts/mem_report.sh`: the live demo (core + ai) fits a 16 GB laptop.
- GDPR: no crew data, leisure craft out of Gold, processing register in `governance/gdpr/register.md`.
- Security: every port bound to localhost, secrets only in `.env`, BI tools on a read-only login.

## If something goes wrong

| Symptom | Fix |
|---|---|
| Header shows **Reconnecting** | `docker compose ps`; the API reconnects by itself once it is back |
| No vessels | `docker compose logs ais-producer`; check `OPENWATERS_*` in `.env` |
| No MARLEY ETA on any vessel | `docker compose logs stream-processor`: no `data/models/marley-eta.json` (train a champion), or `ref.ports` empty (run `marley_pipeline`) |
| Superset charts empty | Gold not built yet: run `marley_pipeline` in Airflow |
| Agent says it is **offline** | `ai` profile not up, or `ollama pull qwen3.5:0.8b` (the `AGENT_MODEL`) not done (the message says which) |
| Agent is slow | CPU inference: the first question loads the model (~30 s); keep questions to one vessel or port |
