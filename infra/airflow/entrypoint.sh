#!/usr/bin/env bash
# Defines the marley_postgres Airflow connection from POSTGRES_*, with the password URL-encoded,
# sets the web UI login (admin / AIRFLOW_ADMIN_PASSWORD) when starting the server, then hands over
# to the stock Airflow entrypoint. (The metadata DB URL uses
# AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD instead, which also works for `docker compose exec`.)
set -euo pipefail

AIRFLOW_CONN_MARLEY_POSTGRES="$(python /opt/marley/bin/pg_url.py postgres "${POSTGRES_DB}")"
export AIRFLOW_CONN_MARLEY_POSTGRES

# A restart after a crash keeps the container's files. A leftover webserver/scheduler PID file makes
# the webserver exit with "Already running on PID ..." and the UI never comes back.
rm -f "${AIRFLOW_HOME:-/opt/airflow}"/airflow-*.pid
# Spark jobs killed mid-run (container crash, OOM) leave their scratch dirs in /tmp: GBs per run.
# Nothing runs yet at this point, so every one of them is stale.
rm -rf /tmp/spark-* /tmp/blockmgr-*

if [[ "${1:-}" == "standalone" && -n "${AIRFLOW_ADMIN_PASSWORD:-}" ]]; then
  airflow db migrate >/dev/null
  # Reset first: `users create` exits 0 without changing anything when the user already exists.
  airflow users reset-password --username admin --password "${AIRFLOW_ADMIN_PASSWORD}" >/dev/null 2>&1 \
    || airflow users create --username admin --password "${AIRFLOW_ADMIN_PASSWORD}" --role Admin \
      --firstname Admin --lastname MARLEY --email admin@localhost >/dev/null
fi

exec /entrypoint "$@"
