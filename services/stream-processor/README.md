# Stream processor (Quix Streams, FR-06)

Scores live positions with the champion ETA model and publishes ETA predictions with their main factors (FR-11).
Compose service `stream-processor` (profile `core`, 256 MB), image `marley/app`, `python -m stream_processor`.

```
ais.positions -> Scorer (features: ml/features.py, model: ml/model.py) -> eta.predictions -> Kafka Connect
             -> serving.eta_predictions (latest per vessel) + serving.eta_predictions_history (drift, FR-10)
```

- **Model:** `data/models/marley-eta.json`, exported by `ml/train.py` when a version becomes `champion` in MLflow,
  mounted read-only at `/models`. Checked every minute and reloaded when it changes: retraining goes live without a
  restart, and live scoring needs neither MLflow nor Spark (the `batch` profile can stay down). Without the file
  the processor consumes positions and skips them.
- **Who is scored:** a vessel under way (SOG >= 0.5 kn, not anchored or moored), whose AIS destination matches a
  port in `ref.ports` (same rule as Silver, `rules.match_destination`), and which is not yet inside that port.
  One prediction per vessel per `ETA_PREDICTION_INTERVAL_S` (180 s), or sooner when its destination changes.
- **Context** (PostgreSQL, cached in memory): static data every 30 s (incremental), ports, latest Frost weather
  (under 3 h old) and arrivals per port every 10 min. A database outage keeps the last good cache.
- **State:** the rolling last hour per vessel (average and closing speed) is kept in memory; no Quix state store
  or changelog topic. **Restart:** offsets are committed by the consumer group `marley-eta-scorer`, so scoring
  resumes where it stopped (at-least-once; a replayed prediction is an idempotent upsert).
- `minutes_remaining` counts from `predicted_at` (now), not from the position time.

Tests: `python -m pytest` in this folder (no Kafka or PostgreSQL needed).

## Topic contract

**Input: `ais.positions`.** The key is the MMSI and the value is a Kafka Connect JSON envelope. Read `value["payload"]`:

| field | type | note |
|---|---|---|
| mmsi | int64 | |
| ts | int64 (epoch ms) | receiver timestamp |
| lat, lon | double | |
| sog | double, nullable | knots |
| cog | double, nullable | degrees |
| heading | int32, nullable | |
| nav_status | int32, nullable | |
| msg_type | int32 | 1, 2, 3, 18 or 19 |
| received_at | int64 (epoch ms) | |

**Also useful: `ais.static`.** It is compacted, with the latest record per MMSI. Fields: `destination`, `ais_eta`, `ship_type`, `length`, `draught`, among others.

**Output: `eta.predictions`.** The key is the MMSI and the value must be a Connect JSON envelope, because Kafka Connect sinks it to `serving.eta_predictions` (upsert) and to `serving.eta_predictions_history`:

```json
{"schema": {"type": "struct", "name": "marley.eta.Prediction", "optional": false, "fields": [
  {"field": "mmsi", "type": "int64", "optional": false},
  {"field": "predicted_at", "type": "int64", "optional": false, "name": "org.apache.kafka.connect.data.Timestamp", "version": 1},
  {"field": "destination_port_id", "type": "string", "optional": true},
  {"field": "eta_predicted", "type": "int64", "optional": true, "name": "org.apache.kafka.connect.data.Timestamp", "version": 1},
  {"field": "minutes_remaining", "type": "double", "optional": true},
  {"field": "ais_eta", "type": "int64", "optional": true, "name": "org.apache.kafka.connect.data.Timestamp", "version": 1},
  {"field": "model_name", "type": "string", "optional": true},
  {"field": "model_version", "type": "string", "optional": true},
  {"field": "factors", "type": "string", "optional": true}
 ]},
 "payload": {"mmsi": 257000000, "predicted_at": 1764763200000, "...": "..."}}
```

`factors` is a JSON **string**. PostgreSQL stores it as `jsonb` because the JDBC URL sets `stringtype=unspecified`.

`factors` holds the 5 largest contributions in minutes, keyed by readable feature names, e.g.
`{"remaining distance": 182.4, "closing speed (1 h)": -21.0, "wind speed": 6.3}`.
