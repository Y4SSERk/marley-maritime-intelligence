# Airflow + Spark (local mode) + MLflow in one image. Build context: repository root.
# The same image runs the mlflow service (tracking server), so training jobs and the server
# share one MLflow version and no separate MLflow image is needed.
# Python 3.11, not 3.12 like the services: Spark 3.5 (pyspark/delta-spark) supports Python up to 3.11.
# The slim base has no providers (the default one bundles ~25 we never use, about 0.7 GB unpacked);
# pipelines/pyproject.toml adds only the PostgreSQL provider (DAG SQL tasks) and boto3 (MLflow artifacts on MinIO).
FROM apache/airflow:slim-2.10.3-python3.11
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /usr/local/bin/uv

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java
ENV JAVA_HOME=/opt/java

USER airflow
# Spark downloads its extra jars (Delta, S3A, Kafka, PostgreSQL) here on first run; mounted as a volume.
RUN mkdir -p /home/airflow/.ivy2

# The base image keeps Airflow in a virtualenv (/home/airflow/.local). uv sync makes it match
# pipelines/uv.lock exactly: Airflow's tested versions (its constraints are part of the lock), our pins
# for Spark, Delta, MLflow and Great Expectations. The base image's pip and its old uv (0.4.1, first on PATH)
# are removed: uv 0.14 in /usr/local/bin manages the environment.
# No download cache: Docker's layer cache already skips this step until pipelines/uv.lock changes
# (then it downloads again; pyspark alone is 300 MB). The install itself peaks at ~400 MB of memory.
# No bytecode compile: the base image ships none, and compiling the whole environment adds ~190 MB.
# Python writes it on first import instead (the environment belongs to the airflow user).
ENV UV_PROJECT_ENVIRONMENT=/home/airflow/.local UV_NO_CACHE=1 UV_PYTHON_DOWNLOADS=never
RUN --mount=type=bind,source=pipelines/pyproject.toml,target=/tmp/marley/pyproject.toml \
    --mount=type=bind,source=pipelines/uv.lock,target=/tmp/marley/uv.lock \
    cd /tmp/marley && /usr/local/bin/uv sync --frozen --no-dev --no-install-project \
    && /usr/local/bin/uv pip uninstall pip uv

# Small scripts last: changing one rebuilds only these layers, not the 2.8 GB install above.
COPY infra/scripts/pg_url.py /opt/marley/bin/pg_url.py
COPY infra/airflow/entrypoint.sh /opt/marley/bin/entrypoint.sh
COPY infra/mlflow/entrypoint.sh /opt/marley/bin/mlflow-entrypoint.sh
ENTRYPOINT ["/usr/bin/dumb-init", "--", "/bin/bash", "/opt/marley/bin/entrypoint.sh"]
