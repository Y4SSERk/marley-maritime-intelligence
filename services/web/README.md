# Web app: live map and agent chat

React + TypeScript + MapLibre, built with Vite. Two views:

- **Map:** every live vessel (position in the last 30 minutes), coloured by type, arrows for vessels under way.
  Click or search a vessel (name or MMSI) to see its MARLEY ETA next to the crew's AIS ETA, the main factors of
  the prediction, its 6-hour track (extended live) and a dashed line to its destination port.
- **Agent:** questions in plain language to `POST /agent/chat`; answers show their sources. "Ask the agent about
  this vessel" on the map opens the chat with the question filled in.

## Run

In the stack, the API serves the built app: `docker compose --profile core up -d --build`, then
http://localhost:8000. The image builds it in a Node stage (`services/Dockerfile`), so there is no web container.

For development, with the core profile running:

```bash
npm ci
npm run dev        # http://localhost:5173, proxies the API and the WebSocket to :8000 (MARLEY_API overrides)
npm run build      # type check + production build in dist/
```

## How live data flows

```
PostgreSQL ──(one poll every 2 s, changes only)──> API LiveFeed ──/ws/live──> LiveVessels store ──(1 redraw per frame)──> MapLibre
```

- `src/live.ts` keeps the vessels outside React. The socket sends one `snapshot`, then `update` messages with the
  changed vessels and the `removed` ones. It reconnects with backoff (1 s to 15 s), and the next snapshot replaces
  whatever was missed.
- `src/MapView.tsx` redraws the GeoJSON source at most once per animation frame. React re-renders only the header
  and the selected vessel's panel.
- The basemap is OpenFreeMap (free, no key). Set `VITE_MAP_STYLE` at build time to use another style.

Vessel groups follow `pipelines/transform/rules.py` `vessel_type`, so the map, Gold and Superset use the same classes.
