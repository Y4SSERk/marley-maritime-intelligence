# API (FastAPI)

The single HTTP entry point for the web app, the agent and other clients. It reads PostgreSQL (`serving.*`, `ref.*`)
and serves the React build at `/`. Interactive docs: http://localhost:8000/docs.

| Endpoint | Use |
|---|---|
| `GET /vessels` | Live vessels (`bbox`, `under_way`, `max_age_min`, `limit`) |
| `GET /vessels/{mmsi}` · `/track` · `/eta` · `/weather` | Status, track, ETA prediction and factors, weather on route (agent tools) |
| `GET /ports` · `/ports/{port}/arrivals` | Reference ports; expected and recent arrivals (UN/LOCODE or name) |
| `GET /weather/latest` | Latest Frost observations near a point |
| `GET /traffic/density` | Distinct vessels per ~2 km cell over the last hours (map heatmap; cached 5 min) |
| `WS /ws/live` | Live map feed: `snapshot`, then `update` messages with `vessels` and `removed` |
| `POST /agent/chat` | Assistant: question to query to answer, with sources (see services/agent) |
| `GET /health` | Database check, used by Docker |

## Live feed

`app/live.py` polls PostgreSQL once every `LIVE_POLL_INTERVAL_S` (2 s), however many maps are open, and only while
at least one is. Each poll reads the vessels whose position, prediction or static data changed since the last one
(looking back 30 s more, because Kafka Connect commits rows after their timestamps), skips rows already sent, and pushes
the changes to every client. New clients get their snapshot from memory. A client that falls 30 messages behind gets a
fresh snapshot instead of a backlog. A failed poll (e.g. PostgreSQL restarting) is retried while the sockets stay open.

Measured on the live Open Waters feed (about 1,700 live vessels): median 1.5 s from the producer receiving a position
to the browser, 20-40 changed vessels per update, the same single query for 1 or 10 maps.

## Test

```bash
uv run pytest -q          # in this folder: unit tests, no database (or `make test` at the root)
```

End-to-end tests against the running stack: `tests/e2e` at the repository root.
