# Architecture

A rendered diagram (components, flows, layers) is in [`architecture.svg`](architecture.svg).

## Lambda architecture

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

## Medallion layers

| Layer | Content | Quality gate |
|---|---|---|
| **Bronze** | Raw AIS, HAIS files and Frost responses, append-only | Schema and completeness checks |
| **Silver** | Clean, deduplicated positions; reconstructed voyages with actual arrival | Valid MMSI, coordinates, speed and timestamps |
| **Gold** | ETA feature table, port arrival aggregates, OLAP cube (port × vessel type × time × weather), Lambda reconciliation of live ETAs | Join coverage, feature ranges, reconciliation status |

Failed batches are quarantined and shown on the quality dashboard.

## Data sources

| Source | Provider | Content | Mode | Use |
|---|---|---|---|---|
| Live AIS | [Open Waters API](https://openwaters.io/api/) (Norwegian data from Kystverket via BarentsWatch, NLOD 2.0) | Position, speed, course, static data, declared destination and ETA | Stream (WebSocket) | Live features and scoring |
| Historical AIS (HAIS) | Kystverket (or `pipelines/tools/generate_hais.py`) | Archived AIS messages | Files streamed by Kafka Connect, then batch | Voyages and training labels |
| Weather | MET Norway Frost API | Wind, waves, visibility, precipitation by station | Batch | Weather features along the route |
| Ports, fairways, anchorages | Kystverket [Kystinfo](https://kystinfo.no/) (NLOD 2.0), GeoJSON in `pipelines/reference/kystinfo/` | ISPS port facilities, main and secondary fairways, anchorage areas (EPSG:3575, reprojected to WGS 84 on load) | Static | Destination and arrival detection, distance along the fairway, anchored vs arrived |

**Live AIS licences:** Open Waters merges several feeds and tags each message with its `source` and `license`. In Norway most data is Kystverket's (via BarentsWatch, NLOD 2.0), with some community stations (CC0) and aisstream.io. `ais.raw` and `bronze.ais_raw` keep these fields (plus `station`), so Silver can filter by licence and Open Waters is credited as the source.

## Governance, security and GDPR

- **Catalogue:** one YAML data contract per table (owner, source, schema, refresh rate, lineage) in
  [`governance/contracts`](../governance/README.md), checked against the database schema in CI and rendered as a
  browsable catalogue with a lineage graph: [`governance/CATALOG.md`](../governance/CATALOG.md). Use Delta time travel for audit.
- **Security:** secrets live in env files kept out of Git. Roles are `admin`, `engineer` and `analyst` (read-only Gold and dashboards). All services bind to `localhost`.
- **GDPR:** collect no crew data. Leisure vessels are excluded from Gold. Retention is enforced in code: a weekly
  purge deletes Bronze, Silver and quarantine rows older than 365 days (`transform.maintenance`), the API prunes
  live tables. The processing register (purpose, retention, legal basis) and source licences are in
  [`governance/gdpr/register.md`](../governance/gdpr/register.md).
