#!/bin/sh
# Registers (or updates) every connector in connectors/. The file name is the connector name;
# each file holds only what differs from connectors/_defaults.json.
set -eu

CONNECT_URL="${CONNECT_URL:-http://kafka-connect:8083}"
DIR="$(dirname "$0")/connectors"

echo "Waiting for Kafka Connect at $CONNECT_URL ..."
until curl -fsS "$CONNECT_URL/connectors" >/dev/null 2>&1; do sleep 3; done

for file in "$DIR"/*.json; do
  name=$(basename "$file" .json)
  case "$name" in _*) continue ;; esac
  echo "Registering $name"
  jq -s '.[0] * .[1]' "$DIR/_defaults.json" "$file" \
    | curl -fsS -X PUT -H "Content-Type: application/json" --data @- \
        "$CONNECT_URL/connectors/$name/config" >/dev/null
done

echo "Registered connectors:"
curl -fsS "$CONNECT_URL/connectors"
echo
