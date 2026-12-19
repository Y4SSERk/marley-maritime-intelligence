#!/bin/bash
# Creates MARLEY topics (auto-create is disabled on the broker) and applies their configs.
# Safe to re-run: existing topics get the configs below too.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:29092}"
HOUR=3600000
DAY=$((24 * HOUR))

# segment.ms matters as much as retention.ms: Kafka deletes whole closed segments only, and the default
# segment (1 GB) would never close at our message rate, so nothing would ever be deleted.
topic() {
  local name=$1 configs=$2
  kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions 1 --replication-factor 1
  kafka-configs.sh --bootstrap-server "$BOOTSTRAP" --alter \
    --entity-type topics --entity-name "$name" --add-config "$configs"
}

# Every NMEA line received from Open Waters, with source and licence. Read daily into Bronze; 7 days
# covers a week without the batch profile, so no training data is lost (about 25 MB a day).
topic ais.raw         "retention.ms=$((7 * DAY)),segment.ms=$((6 * HOUR))"
# HAIS export lines streamed by Kafka Connect (SpoolDir source, one record per line, file name and line
# number in the headers). Read daily into bronze.hais, like ais.raw.
topic hais.raw        "retention.ms=$((7 * DAY)),segment.ms=$((6 * HOUR))"
# Decoded, down-sampled positions keyed by MMSI (Connect envelope JSON).
topic ais.positions   "retention.ms=$DAY,segment.ms=$((6 * HOUR))"
# Static/voyage data keyed by MMSI; compacted = latest value per vessel.
topic ais.static      "cleanup.policy=compact,segment.ms=$DAY"
# Live ETA predictions from the stream processor, keyed by MMSI.
topic eta.predictions "retention.ms=$DAY,segment.ms=$((6 * HOUR))"
# Records Kafka Connect could not convert.
topic dlq.jdbc-sink   "retention.ms=$((7 * DAY)),segment.ms=$DAY"

kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list
