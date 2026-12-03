# Airflow + Spark (local mode) in one image. Build context: repository root.
FROM apache/airflow:2.10.3-python3.11

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java
ENV JAVA_HOME=/opt/java

USER airflow
# Spark downloads its extra jars (Delta, S3A, Kafka, PostgreSQL) here on first run; mounted as a volume.
RUN mkdir -p /home/airflow/.ivy2

COPY pipelines/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt
