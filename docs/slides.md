# MARLEY

Weather- and traffic-aware vessel ETA prediction in Norwegian waters

Yasser Khattach, Zineb El Ayachi, Omar Haddout. Supervisor: Ayoub Esswidi. 5 AIDS, 2026

## The problem: declared ETAs cannot be trusted

- Every vessel broadcasts its position several times a minute (AIS), plus an ETA typed by the crew
- Declared ETAs are stale for days, blind to weather and port congestion
- In our data, the mean error of the declared ETA is 33 days
- Ports, pilots and planners need an ETA that moves with the vessel
- Question: how many minutes until a vessel under way reaches its port?

## Data: one live stream, history, weather, geography

| Source | Mode | Volume |
|---|---|---|
| Live AIS (Open Waters, Kystverket) | WebSocket stream into Kafka | ~740 moving vessels, ~25 MB/day |
| Historical AIS (HAIS) | Files streamed by Kafka Connect | 2-6 M rows/day (estimate) |
| MET Norway Frost | REST API, daily | Wind, gusts, waves, visibility |
| Kystverket Kystinfo | GeoJSON | 253 ports, fairways, anchorages |

- No HAIS export yet: a generator writes realistic files (1.2 M to 26 M rows)

## Architecture: Lambda on a medallion lakehouse

![](architecture.png)

## Why Lambda, and how its risks are handled

- History (voyages, weather joins, training) and seconds of latency: one path for each
- Kappa rejected: history is files; replaying months of AIS per change costs more than Spark on Delta
- Both paths reconciled in Gold: each live ETA next to the actual arrival (arrived, pending, no_arrival)
- Logic written once: features shared by training and live scoring; rules in one module
- Limits: two paths to run; speed view provisional until the daily batch; 7-day Kafka retention

## Ingestion and lakehouse

- Kafka (KRaft) carries live AIS; Kafka Connect streams HAIS files in and sinks topics to PostgreSQL
- Bronze: data as received, Kafka offsets, ingestion time; each message lands once
- Silver: decoded, typed, deduplicated, voyages and actual arrivals reconstructed
- Gold: arrivals with weather, daily aggregates, OLAP cube, ML features, reconciliation
- Great Expectations gates at each layer: 132 runs, all passed; failures quarantined

## Analytics: the Spark SQL cube

- GROUP BY CUBE over port x vessel type x month x weather condition
- 16 grouping levels, 1 990 cells over 962 arrivals (one week of live data)
- Arrivals: passenger 349, cargo 225, high-speed 150, service 103
- Read by Superset: voyage time by weather, port x weather pivot

## Machine learning: features and protocol

- Label: minutes until the detected arrival, every 5 min of the voyage (horizon 72 h)
- 21 features: voyage, geography, vessel, weather, traffic, time
- Target: actual time / (distance / speed); Spark MLlib GBT, 80 trees, depth 6
- Time-based split: newest 20 % of voyages for the test
- Must beat two baselines: distance / speed, and the declared AIS ETA

## Machine learning: results

| Metric | Value |
|---|---|
| Model test MAE | 62.0 min |
| Distance / speed baseline | 77.7 min (model 20 % better) |
| Declared AIS ETA baseline | 47 207 min |
| RMSE | 120.4 min |
| MAE within 10 nm of port | 60.5 min (was 72.6) |
| MAE calm / moderate wind | 70.6 / 155.1 min |

- 927 voyages, 11 796 training rows, 3 695 test rows; registered as champion (version 6) in MLflow
- Trained on the final leg of each voyage: round trips and stops outside the port no longer pollute the labels

## MLOps: one DAG, tracked models, drift

- Airflow marley_pipeline: reference, bronze, silver, gold, ml (one Spark job at a time)
- MLflow logs parameters, metrics and the Delta versions of the training data
- Champion exported to the stream processor; factors explain each prediction
- Daily: rolling MAE of live ETAs vs actual arrivals; retrain when 20 % worse

## Restitution: live map, Superset, Grafana

- Live map: vessels, tracks, MARLEY ETA next to the AIS ETA, main factors; 1.5 s from receipt to screen
- Superset: arrivals per day and port, busiest ports, traffic mix, cube charts
- Grafana (30 s refresh): speed layer health, quality gates, model accuracy and drift
- Assistant: rules first, a 0.8B local LLM only when needed (simpler than the planned LangGraph agent, report B.2); says when data is missing

## Governance, security and GDPR

- Catalogue: 28 data contracts checked against the schema in CI, rendered with a lineage graph
- Security: localhost only, secrets out of Git, roles admin / engineer / analyst, read-only BI login
- GDPR: no crew data; leisure craft out of Gold; art. 30 register with balancing test
- Retention in code: weekly purge after 365 days; live tables pruned after 3 and 14 days

## Limits and next steps

- One week of live history: load HAIS and retrain (the pipeline is ready)
- Coastal weather stations only: add forecast grids along the route
- Waiting at anchor not modelled: berth schedules would cut the long tail
- Local Spark and one Kafka broker: same code on a cluster
- Leisure MMSI kept up to 365 days in Bronze and Silver: pseudonymise at ingestion

## Live demo

- Live AIS flowing to the map, ETA and factors
- Kafka Connect streaming HAIS files; Airflow running marley_pipeline
- Quality gates and drift in Grafana; the cube in Superset; the champion in MLflow
- The assistant answering, and admitting missing data

Thank you. Questions?
