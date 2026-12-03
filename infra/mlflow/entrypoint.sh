#!/bin/sh
# Starts the MLflow tracking server (runs in the Airflow image, see infra/airflow/Dockerfile).
# The backend URL is built at runtime with the password URL-encoded and passed through
# MLFLOW_BACKEND_STORE_URI (read by `mlflow server`), so it never appears in `ps`.
# One worker: a single user does not need gunicorn's default of 4 (each one holds ~150 MB).
set -eu

MLFLOW_BACKEND_STORE_URI="$(python /opt/marley/bin/pg_url.py postgresql mlflow)"
export MLFLOW_BACKEND_STORE_URI

exec mlflow server \
  --host 0.0.0.0 --port 5000 \
  --workers 1 \
  --artifacts-destination s3://mlflow \
  --serve-artifacts
