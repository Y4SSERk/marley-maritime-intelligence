# Web app (React + TypeScript + MapLibre) — TODO

There are two views:

- **Map:** open the `ws://localhost:8000/ws/live` WebSocket. It sends one `snapshot`, then `update` messages. Load tracks with `GET /vessels/{mmsi}/track` and show the predicted ETA next to the AIS ETA.
- **Chat:** `POST /agent/chat`.

The API allows CORS from `API_CORS_ORIGINS` (default `http://localhost:5173`, the Vite dev server). Remember to uncomment the `web` service in `docker-compose.yml`.
