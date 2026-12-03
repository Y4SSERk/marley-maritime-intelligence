#!/usr/bin/env bash
# Restart and offset test of the speed layer (NFR reliability: "stream processing resumes from
# Kafka offsets after a restart without data loss"). Run from the repository root with the core
# profile up and live AIS flowing:
#
#   docker compose --profile core up -d
#   bash infra/scripts/restart_test.sh            # Kafka Connect outage + broker restart
#   OUTAGE_S=120 bash infra/scripts/restart_test.sh
#
# 1. Kafka Connect outage: stop the sink while the producer keeps writing, start it again, and
#    check that the sink consumer group resumes from its committed offset and gets past the offset
#    the topic had reached (nothing skipped), and that positions received during the outage are in
#    PostgreSQL. (Connect commits offsets on a flush interval, so under live traffic the committed
#    lag never stays at 0: "caught up" means committed >= the offset reached during the outage.)
# 2. Broker restart: restart Kafka and check that the producer reconnects (new messages on
#    ais.raw), and that the sink resumes from its committed offset.
# Exit code 0 = every check passed.
set -euo pipefail
cd "$(dirname "$0")/../.."
export COMPOSE_PROFILES="${COMPOSE_PROFILES:-core}"  # the services below belong to the core profile

OUTAGE_S="${OUTAGE_S:-60}"
TIMEOUT_S="${TIMEOUT_S:-300}"
GROUP=connect-pg-sink-ais-positions
TOPIC=ais.positions
failures=0

log() { printf '%s  %s\n' "$(date -u +%H:%M:%S)" "$*"; }
pass() { log "PASS  $*"; }
fail() { log "FAIL  $*"; failures=$((failures + 1)); }

sql() {
  docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$0"' "$1" 2>/dev/null | tr -d '[:space:]'
}

# Sum of the log-end offsets of a topic.
end_offset() {
  docker compose exec -T kafka kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$1" 2>/dev/null \
    | awk -F: '{ s += $3 } END { print s + 0 }'
}

# "committed lag" of the sink group on its topic; empty while the group has no committed offsets.
group_state() {
  docker compose exec -T kafka kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
    --describe --group "$GROUP" 2>/dev/null \
    | awk -v t="$TOPIC" '$2 == t && $4 ~ /^[0-9]+$/ { c += $4; l += $6 } END { if (NR) print c, l }'
}

wait_healthy() {
  local service=$1 deadline=$((SECONDS + TIMEOUT_S))
  until [ "$(docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q "$service")" 2>/dev/null)" = healthy ]; do
    [ $SECONDS -lt $deadline ] || { fail "$service not healthy after ${TIMEOUT_S}s"; return 1; }
    sleep 3
  done
}

# Wait until the sink has committed at least offset $1 (summed over partitions).
wait_caught_up() {
  local target=$1 deadline=$((SECONDS + TIMEOUT_S)) committed lag
  while :; do
    read -r committed lag <<<"$(group_state || true)"
    if [ -n "${committed:-}" ] && [ "$committed" -ge "$target" ]; then
      echo "$committed (lag $lag)"
      return 0
    fi
    [ $SECONDS -lt $deadline ] || { echo "${committed:-none}"; return 1; }
    sleep 5
  done
}

log "Preconditions"
for s in kafka kafka-connect ais-producer postgres; do wait_healthy "$s"; done
before=$(sql "SELECT count(*) FROM serving.ais_positions")
log "serving.ais_positions has $before rows; $TOPIC end offset $(end_offset $TOPIC)"

# ---------------------------------------------------------------- 1. Connect outage
log "1. Stopping kafka-connect for ${OUTAGE_S}s while AIS keeps flowing"
down_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
docker compose stop kafka-connect >/dev/null
sleep "$OUTAGE_S"
target=$(end_offset $TOPIC)
up_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
log "Topic reached offset $target during the outage; starting kafka-connect"
docker compose start kafka-connect >/dev/null
wait_healthy kafka-connect

if committed=$(wait_caught_up "$target"); then
  pass "sink resumed from its committed offset and caught up: committed $committed >= $target"
else
  fail "sink did not catch up to $target within ${TIMEOUT_S}s (committed $committed)"
fi
during=$(sql "SELECT count(*) FROM serving.ais_positions WHERE received_at BETWEEN '$down_at' AND '$up_at'")
if [ "$during" -gt 0 ]; then
  pass "$during positions received during the outage reached PostgreSQL"
else
  fail "no positions from the outage window in PostgreSQL (is live AIS flowing?)"
fi

# ---------------------------------------------------------------- 2. broker restart
raw_before=$(end_offset ais.raw)
log "2. Restarting the Kafka broker (ais.raw at $raw_before)"
docker compose restart kafka >/dev/null
wait_healthy kafka
deadline=$((SECONDS + TIMEOUT_S))
until [ "$(end_offset ais.raw)" -gt "$raw_before" ]; do
  [ $SECONDS -lt $deadline ] || break
  sleep 5
done
raw_after=$(end_offset ais.raw)
if [ "$raw_after" -gt "$raw_before" ]; then
  pass "producer reconnected after the broker restart (ais.raw $raw_before -> $raw_after)"
else
  fail "no new messages on ais.raw ${TIMEOUT_S}s after the broker restart"
fi
target=$(end_offset $TOPIC)
if committed=$(wait_caught_up "$target"); then
  pass "sink resumed after the broker restart: committed $committed >= $target"
else
  fail "sink did not resume after the broker restart (committed $committed, target $target)"
fi
after=$(sql "SELECT count(*) FROM serving.ais_positions")
log "serving.ais_positions: $before -> $after rows"

dlq=$(end_offset dlq.jdbc-sink)
[ "$dlq" -eq 0 ] && pass "dead-letter queue is empty" || log "NOTE  dlq.jdbc-sink holds $dlq records (conversion errors, not losses)"

if [ "$failures" -eq 0 ]; then log "All restart checks passed"; else log "$failures check(s) failed"; fi
exit "$failures"
