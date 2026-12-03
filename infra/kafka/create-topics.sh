#!/bin/bash
# Creates MARLEY topics (auto-create is disabled on the broker). Safe to re-run.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:29092}"

create() {
  local topic=$1 partitions=$2
  shift 2
  local args=()
  for cfg in "$@"; do args+=(--config "$cfg"); done
  kafka-topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$topic" --partitions "$partitions" --replication-factor 1 "${args[@]}"
}

# Every NMEA line received from Open Waters, with source and licence. Read daily into Bronze, so keep 3 days.
create ais.raw         3 retention.ms=259200000
# Decoded, down-sampled positions keyed by MMSI (Connect envelope JSON).
create ais.positions   3 retention.ms=86400000
# Static/voyage data keyed by MMSI; compacted = latest value per vessel.
create ais.static      1 cleanup.policy=compact
# Live ETA predictions from the stream processor, keyed by MMSI.
create eta.predictions 3 retention.ms=86400000
# Records Kafka Connect could not convert.
create dlq.jdbc-sink   1 retention.ms=604800000

kafka-topics --bootstrap-server "$BOOTSTRAP" --list
