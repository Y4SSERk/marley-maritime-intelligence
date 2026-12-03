#!/bin/sh
# Creates the lakehouse bucket (bronze/, silver/, gold/ prefixes) and the MLflow artifact bucket.
set -eu

until mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do
  echo "Waiting for MinIO ..."
  sleep 2
done

mc mb --ignore-existing "local/${LAKEHOUSE_BUCKET:-lakehouse}"
mc mb --ignore-existing local/mlflow
mc ls local
