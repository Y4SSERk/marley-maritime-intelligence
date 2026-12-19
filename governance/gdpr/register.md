# Record of processing activities (GDPR art. 30)

**Controller:** the MARLEY project team (PFA 5 AIDS, 2026): Yasser Khattach, Zineb El Ayachi, Omar Haddout.
Supervisor: Ayoub Esswidi. **Contact for data questions:** the governance lead (Omar Haddout).
Last review: 2026-12-19. Review this register when a source, table or retention rule changes.

## What personal data MARLEY touches

MARLEY processes vessel data, not data about people. **No crew or passenger data is collected.**
The one indirect link is the **MMSI of a leisure craft** (AIS ship types 36 sailing and 37 pleasure craft): a
private boat's MMSI, name or call sign can point to its owner. Commercial vessels belong to companies, and their
AIS broadcast is public by law (SOLAS chapter V). Kystverket's open data already leaves out leisure craft under
45 m and fishing vessels under 15 m.

## Processing activities

| # | Activity | Purpose | Data | Legal basis | Retention | Enforced by |
|---|---|---|---|---|---|---|
| 1 | Live AIS ingestion | Live map and live ETA (FR-01, FR-06, FR-07) | MMSI, position, speed, course, static and voyage data of vessels in Norwegian waters | Legitimate interest (art. 6(1)(f)) in research on public, openly licensed broadcast data | Kafka `ais.raw` 7 days, `ais.positions` 1 day, `ais.static` compacted; `serving.ais_positions` 3 days; `serving.vessel_latest` and `vessel_static` one row per vessel | Kafka `retention.ms` (infra/kafka/create-topics.sh); API housekeeping (services/api/app/housekeeping.py) |
| 2 | Historical AIS and voyage reconstruction | Training labels and arrival statistics (FR-02, FR-03) | Same as 1, from Kystverket HAIS files (streamed by Kafka Connect through `hais.raw`, 7 days) | Legitimate interest (art. 6(1)(f)) | Bronze, Silver and quarantine 365 days; files physically removed by `VACUUM` 30 days later | **Automated**: weekly purge in `transform.maintenance` (`marley_pipeline` DAG, Sundays), then Delta `VACUUM` |
| 3 | Gold aggregates and dashboards | Port arrival analytics (FR-08) | Arrivals per vessel; leisure craft removed | Legitimate interest (art. 6(1)(f)) | Rebuilt daily; Delta history for audit | `GOLD_EXCLUDE_LEISURE=true` (default) in the gold job |
| 4 | ETA model and predictions | Arrival time prediction and monitoring (FR-05, FR-06, FR-10) | Features derived from 1-3; predictions per MMSI | Legitimate interest (art. 6(1)(f)) | `eta_predictions` one row per vessel; history 14 days; `gold.eta_reconciliation` the last 14 days, leisure craft removed; MLflow runs for the project | API housekeeping (history); Gold rebuild (reconciliation) |
| 5 | AI agent | Answer questions on vessels, ports, ETAs (FR-09) | Questions typed by users; answers built from tables 1-4 | Legitimate interest; users are project members | Not stored by the API (no chat log table) | Design: the agent runs on a local LLM (Ollama), nothing leaves the laptop |
| 6 | Weather | Weather features (FR-04) | Station observations, no personal data | Not applicable | 365 days | Weekly purge in `transform.maintenance` |

**Balancing test (legitimate interest).** The data is broadcast publicly for safety at sea and published by
Kystverket under NLOD 2.0. MARLEY uses it for research on arrival times, keeps it on one laptop, shares no
row-level data outside the team, drops leisure craft from Gold and collects nothing about people. The impact on
an owner of a leisure craft is minimal, and the measures below limit it further.

## Measures

- **Minimisation:** no crew data; leisure craft excluded from Gold, the analytical layer the dashboards and the
  model use; dashboards show aggregates and vessel types, not owners.
- **Security:** every service binds to `127.0.0.1`; secrets live in `.env` (git-ignored), and each container
  gets only the variables it needs; Superset and Grafana read through `marley_bi`, a read-only login with engineer
  rights (`infra/postgres/roles.sql`); roles are `admin`, `engineer` and `analyst` (read-only Gold and reference
  data); Superset and Grafana have admin passwords from `.env`.
- **Audit:** Delta time travel keeps earlier versions of Bronze, Silver and Gold tables; quality-gate results are
  stored in `serving.dq_runs` and `serving.dq_results`.
- **Rights requests:** an owner can ask to have a leisure craft removed. Remove its MMSI from Bronze and
  Silver (Delta `DELETE`, then `VACUUM`) and from `serving.*`; Gold has none.
- **No transfers:** everything runs on one laptop; the local LLM means questions are not sent to a third party.
  The web map loads basemap tiles from OpenFreeMap, which sees the user's IP address and the map area viewed,
  but no vessel data.

## Sources and licences (credited in the UI and the README)

| Source | Provider | Licence | Attribution |
|---|---|---|---|
| Live AIS | Open Waters API, mostly Kystverket via BarentsWatch; community stations; aisstream.io | NLOD 2.0 (Kystverket); per-message `license` for other feeds (e.g. CC0) | "Contains data under the Norwegian licence for Open Government data (NLOD) distributed by the Norwegian Coastal Administration", Open Waters credited as the source |
| Historical AIS (HAIS) | Kystverket | NLOD 2.0 | as above |
| Weather | MET Norway, Frost API | NLOD 2.0 and CC BY 4.0 | "Data from MET Norway" |
| Ports, fairways, anchorages | Kystverket Kystinfo | NLOD 2.0 | as for AIS |
| Basemap (web app) | OpenFreeMap, OpenMapTiles, OpenStreetMap contributors | ODbL (data), free tile service | Shown on the map |
