"""Kafka Connect JSON envelopes.

There is no schema registry in the stack, so records sunk by the JDBC connector carry their
schema inline: {"schema": {...}, "payload": {...}}. Consumers (e.g. the stream processor)
read the "payload" field.
"""

from __future__ import annotations

import json
from typing import Any

TIMESTAMP = "org.apache.kafka.connect.data.Timestamp"  # int64 epoch milliseconds


def _field(name: str, type_: str, optional: bool = True, logical: str | None = None) -> dict[str, Any]:
    spec: dict[str, Any] = {"field": name, "type": type_, "optional": optional}
    if logical:
        spec.update(name=logical, version=1)
    return spec


POSITION_SCHEMA: dict[str, Any] = {
    "type": "struct",
    "name": "marley.ais.Position",
    "optional": False,
    "fields": [
        _field("mmsi", "int64", optional=False),
        _field("ts", "int64", optional=False, logical=TIMESTAMP),
        _field("lat", "double", optional=False),
        _field("lon", "double", optional=False),
        _field("sog", "double"),
        _field("cog", "double"),
        _field("heading", "int32"),
        _field("nav_status", "int32"),
        _field("msg_type", "int32", optional=False),
        _field("received_at", "int64", optional=False, logical=TIMESTAMP),
    ],
}

STATIC_SCHEMA: dict[str, Any] = {
    "type": "struct",
    "name": "marley.ais.Static",
    "optional": False,
    "fields": [
        _field("mmsi", "int64", optional=False),
        _field("imo", "int64"),
        _field("call_sign", "string"),
        _field("name", "string"),
        _field("ship_type", "int32"),
        _field("length", "double"),
        _field("beam", "double"),
        _field("draught", "double"),
        _field("destination", "string"),
        _field("ais_eta", "int64", logical=TIMESTAMP),
        _field("updated_at", "int64", optional=False, logical=TIMESTAMP),
    ],
}


def envelope(schema: dict[str, Any], payload: dict[str, Any]) -> bytes:
    return json.dumps({"schema": schema, "payload": payload}, separators=(",", ":")).encode()
