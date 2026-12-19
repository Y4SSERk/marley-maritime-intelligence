# Airflow + Spark (local mode) + MLflow in one image. Build context: repository root.
# The same image runs the mlflow service (tracking server), so training jobs and the server
# share one MLflow version and no separate MLflow image is needed.
# Python 3.11, not 3.12 like the services: Spark 3.5 (pyspark/delta-spark) supports Python up to 3.11.
# The slim base has no providers (the default one bundles ~25 we never use, about 0.7 GB unpacked); the
# install below adds only the PostgreSQL provider (DAG SQL tasks) and boto3 (MLflow artifacts on MinIO).
FROM apache/airflow:slim-2.10.3-python3.11

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java
ENV JAVA_HOME=/opt/java

USER airflow
# Spark downloads its extra jars (Delta, S3A, Kafka, PostgreSQL) here on first run; mounted as a volume.
RUN mkdir -p /home/airflow/.ivy2

# Install against Airflow's official constraints so its own dependencies stay on tested versions.
# Packages pinned with == in requirements.txt are dropped from the constraints, so those pins win
# (confluent-kafka is 2.6.0 in the constraints, 2.16.2 here); pip check then catches real conflicts,
# except the three MLflow extras left out on purpose (pipelines/requirements.txt).
# The pip cache lives in BuildKit, not in the image: rebuilds reuse downloaded wheels (pyspark alone is 300 MB).
COPY pipelines/requirements.txt /tmp/requirements.txt
RUN --mount=type=cache,target=/home/airflow/.cache/pip,uid=50000,gid=0 \
    set -eux; \
    py="$(python -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")')"; \
    curl -fsSL "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${py}.txt" \
      -o /tmp/constraints-airflow.txt; \
    sed -nE 's/^([A-Za-z0-9_.-]+)==.*/\1/p' /tmp/requirements.txt | tr '[:upper:]_.' '[:lower:]--' > /tmp/pinned.txt; \
    awk -F'==' 'NR==FNR { pinned[$0]; next } { name=tolower($1); gsub(/[_.]/, "-", name) } !(name in pinned)' \
      /tmp/pinned.txt /tmp/constraints-airflow.txt > /tmp/constraints.txt; \
    PIP_NO_CACHE_DIR= pip install "apache-airflow==${AIRFLOW_VERSION}" apache-airflow-providers-postgres boto3 \
      -r /tmp/requirements.txt --constraint /tmp/constraints.txt; \
    PIP_NO_CACHE_DIR= pip install --no-deps mlflow==2.17.2; \
    pip check > /tmp/pip-check.txt || true; \
    if grep -vE '^(mlflow 2\.17\.2 requires (scikit-learn|matplotlib|docker),|No broken requirements)' /tmp/pip-check.txt | grep -q .; then \
      cat /tmp/pip-check.txt; exit 1; \
    fi; \
    rm /tmp/constraints-airflow.txt /tmp/constraints.txt /tmp/pinned.txt /tmp/pip-check.txt

# Small scripts last: changing one rebuilds only these layers, not the 2.8 GB install above.
COPY infra/scripts/pg_url.py /opt/marley/bin/pg_url.py
COPY infra/airflow/entrypoint.sh /opt/marley/bin/entrypoint.sh
COPY infra/mlflow/entrypoint.sh /opt/marley/bin/mlflow-entrypoint.sh
ENTRYPOINT ["/usr/bin/dumb-init", "--", "/bin/bash", "/opt/marley/bin/entrypoint.sh"]
