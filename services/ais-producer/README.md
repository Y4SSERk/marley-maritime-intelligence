# AIS producer (FR-01)

Reads the Open Waters live AIS WebSocket and writes every message to Kafka. Compose service `ais-producer`
(profile `core`, 256 MB), image `marley/app`, `python -m ais_producer`.

```
Open Waters WebSocket (NMEA in JSON, up to 2 streams) -> decode (pyais) ->
  ais.raw        every NMEA line, with source and licence      -> Bronze (daily batch read)
  ais.positions  decoded positions, down-sampled per MMSI      -> Kafka Connect -> PostgreSQL, stream processor
  ais.static     type 5 static and voyage data, on change      -> Kafka Connect -> PostgreSQL
```

- **Coverage:** Open Waters allows two concurrent streams per client, each with its own message-rate cap. With a
  personal token (`OPENWATERS_TOKEN`) the default boxes cover the whole Norwegian coast, from the Skagerrak to the
  Russian border, split in two streams of similar traffic; without one they cover the approaches to the five
  reference ports. `OPENWATERS_STREAMS` overrides them (`minLat,minLon,maxLat,maxLon`, `;` between boxes, `|`
  between streams). A warning is logged when a stream runs at 90 % of its cap (events above it are thinned).
- **Lossless raw topic:** `ais.raw` keeps every line, so Bronze can rebuild anything downstream.
  `ais.positions` keeps one position per vessel every `POSITION_MIN_INTERVAL_S` (30 s), enough for the map and
  for scoring. `ais.static` is sent when a vessel's static data changes, and again every hour.
- **Health:** the producer touches a heartbeat file every 10 s while events arrive; the Docker healthcheck marks
  the container unhealthy after 2 minutes of silence. A stream that stays silent for `AIS_STREAM_TIMEOUT_S` (60 s)
  is reconnected, with exponential backoff.
- **Message formats:** `ais.positions` and `ais.static` use the Kafka Connect JSON envelope (schema and payload),
  so the JDBC sinks need no schema registry; contracts in [`governance/contracts`](../../governance/contracts).

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `OPENWATERS_URL` | `wss://ais.openwaters.io/v1/stream` | WebSocket endpoint |
| `OPENWATERS_TOKEN` | empty (anonymous) | Personal token: larger area and higher rate cap |
| `OPENWATERS_STREAMS` | depends on the token | Bounding boxes per stream |
| `OPENWATERS_USER_AGENT` | `marley-ais-producer/0.1` | Sent to Open Waters; put a contact in `.env` |
| `POSITION_MIN_INTERVAL_S` | `30` | Minimum seconds between two positions of one vessel on `ais.positions` |
| `KAFKA_BOOTSTRAP` | `localhost:9092` (`kafka:29092` in Compose) | Kafka brokers |

## Run and test

```bash
docker compose --profile core up -d ais-producer
docker compose logs -f ais-producer          # events per second per stream, and counters every minute
uv run pytest -q                             # in this folder: config parsing and NMEA normalisation, no Kafka needed
```
