#!/usr/bin/env bash
# Defines the marley_postgres Airflow connection from POSTGRES_*, with the password URL-encoded,
# then hands over to the stock Airflow entrypoint. (The metadata DB URL uses
# AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD instead, which also works for `docker compose exec`.)
set -euo pipefail

AIRFLOW_CONN_MARLEY_POSTGRES="$(python /opt/marley/bin/pg_url.py postgres "${POSTGRES_DB}")"
export AIRFLOW_CONN_MARLEY_POSTGRES

exec /entrypoint "$@"
