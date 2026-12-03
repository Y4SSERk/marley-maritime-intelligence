#!/bin/sh
# Registers (or updates) every connector in /connectors. The file name is the connector name.
set -eu

CONNECT_URL="${CONNECT_URL:-http://kafka-connect:8083}"

echo "Waiting for Kafka Connect at $CONNECT_URL ..."
until curl -fsS "$CONNECT_URL/connectors" >/dev/null 2>&1; do sleep 3; done

for file in /connectors/*.json; do
  name=$(basename "$file" .json)
  echo "Registering $name"
  curl -fsS -X PUT -H "Content-Type: application/json" \
    --data @"$file" "$CONNECT_URL/connectors/$name/config" >/dev/null
done

echo "Registered connectors:"
curl -fsS "$CONNECT_URL/connectors"
echo
