"""Kafka Connect envelopes: the schema travels with every record, and matches the payload fields."""

import json

from ais_producer.envelope import POSITION_SCHEMA, STATIC_SCHEMA, TIMESTAMP, envelope


def test_envelope_is_compact_json_with_schema_and_payload() -> None:
    raw = envelope(POSITION_SCHEMA, {"mmsi": 257123456, "ts": 1, "lat": 60.0, "lon": 5.0})
    assert b" " not in raw
    record = json.loads(raw)
    assert record["schema"]["name"] == "marley.ais.Position"
    assert record["payload"]["mmsi"] == 257123456


def test_timestamps_are_logical_and_keys_required() -> None:
    for schema, key, time_fields in (
        (POSITION_SCHEMA, "mmsi", {"ts", "received_at"}),
        (STATIC_SCHEMA, "mmsi", {"ais_eta", "updated_at"}),
    ):
        fields = {f["field"]: f for f in schema["fields"]}
        assert not fields[key]["optional"]
        assert {name for name, f in fields.items() if f.get("name") == TIMESTAMP} == time_fields
        assert all(fields[name]["type"] == "int64" for name in time_fields)
