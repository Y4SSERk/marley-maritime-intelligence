# Stream processor (Quix Streams) — TODO

Scores live positions with the registered MLflow model and publishes ETA predictions.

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

Remember to uncomment the `stream-processor` service in `docker-compose.yml`.
