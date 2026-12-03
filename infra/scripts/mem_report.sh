#!/usr/bin/env bash
# Memory used by each running MARLEY container against its mem_limit, and the total against the
# 16 GB laptop budget. Run from the repository root while a profile is up (and, for the batch
# profile, while a Spark job runs: that is the peak):
#
#   bash infra/scripts/mem_report.sh            # one snapshot
#   WATCH=1 bash infra/scripts/mem_report.sh    # one snapshot every 5 s, keeps the peak per container
set -euo pipefail
cd "$(dirname "$0")/../.."

BUDGET_MIB=$((16 * 1024 - 4 * 1024))  # leave ~4 GB for the OS, Docker Desktop VM overhead and a browser

to_mib() {  # "1.2GiB" / "512MiB" / "800kB" -> MiB
  awk -v v="$1" 'BEGIN {
    n = v + 0; u = v; sub(/^[0-9.]+/, "", u)
    if (u ~ /^G/) n *= 1024; else if (u ~ /^[kK]/) n /= 1024; else if (u ~ /^B$/) n /= 1048576
    printf "%d", n }'
}

declare -A peak limit
snapshot() {
  while read -r name usage lim; do
    used=$(to_mib "$usage")
    limit[$name]=$(to_mib "$lim")
    [ "${peak[$name]:-0}" -ge "$used" ] || peak[$name]=$used
  done < <(docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' $(docker compose ps -q) \
             | awk '{ print $1, $2, $4 }')
}

print() {
  local total=0 limits=0
  printf '%-28s %10s %10s %6s\n' container "used MiB" "limit MiB" "%"
  for name in $(printf '%s\n' "${!peak[@]}" | sort); do
    printf '%-28s %10d %10d %5d%%\n' "$name" "${peak[$name]}" "${limit[$name]}" $((100 * peak[$name] / limit[$name]))
    total=$((total + peak[$name])); limits=$((limits + limit[$name]))
  done
  printf '%-28s %10d %10d\n' TOTAL "$total" "$limits"
  printf 'Budget for containers: %d MiB (16 GB minus ~4 GB for the host). Limits use %d%% of it.\n' \
    "$BUDGET_MIB" $((100 * limits / BUDGET_MIB))
}

if [ -n "${WATCH:-}" ]; then
  trap 'echo; print; exit 0' INT
  while :; do snapshot; clear; print; echo "(Ctrl-C to stop; peaks shown)"; sleep 5; done
else
  snapshot
  print
fi
