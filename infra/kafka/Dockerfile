# One image for the whole Kafka side: broker (KRaft), topic setup, Kafka Connect (JDBC sink + SpoolDir source)
# and connector registration.
# Replaces cp-kafka + cp-kafka-connect + curl (about 4.6 GB) with the official Apache image (about 0.2 GB).

# Only the three jars the PostgreSQL sink needs are kept from the 26 MB connector bundle
# (no Oracle, SQL Server or SQLite drivers).
FROM apache/kafka:3.9.1 AS jdbc
ARG JDBC_VERSION=10.7.6
WORKDIR /tmp/jdbc
RUN wget -q -O jdbc.zip "https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-jdbc/versions/${JDBC_VERSION}/confluentinc-kafka-connect-jdbc-${JDBC_VERSION}.zip" \
 && unzip -q jdbc.zip \
 && mkdir /tmp/plugin \
 && cp */lib/kafka-connect-jdbc-*.jar */lib/common-utils-*.jar */lib/postgresql-*.jar /tmp/plugin/

# Source side: SpoolDir streams HAIS export files dropped in data/landing/hais into the hais.raw topic.
FROM apache/kafka:3.9.1 AS spooldir
# The bundle expects Guava from the Confluent Platform runtime, which the Apache image does not ship.
ARG SPOOLDIR_VERSION=2.0.66
ARG GUAVA_VERSION=33.3.1-jre
WORKDIR /tmp/spooldir
RUN wget -q -O spooldir.zip "https://hub-downloads.confluent.io/api/plugins/jcustenborder/kafka-connect-spooldir/versions/${SPOOLDIR_VERSION}/jcustenborder-kafka-connect-spooldir-${SPOOLDIR_VERSION}.zip" \
 && unzip -q spooldir.zip \
 && mv */lib /tmp/plugin \
 && wget -q -P /tmp/plugin "https://repo1.maven.org/maven2/com/google/guava/guava/${GUAVA_VERSION}/guava-${GUAVA_VERSION}.jar" \
    "https://repo1.maven.org/maven2/com/google/guava/failureaccess/1.0.2/failureaccess-1.0.2.jar"

FROM apache/kafka:3.9.1
USER root
# curl + jq: Connect healthcheck and connector registration. The data dir is created here so a new
# named volume inherits appuser ownership.
RUN apk add --no-cache curl jq \
 && mkdir -p /var/lib/kafka/data \
 && chown appuser:appuser /var/lib/kafka/data
COPY --from=jdbc /tmp/plugin /opt/kafka/plugins/kafka-connect-jdbc
COPY --from=spooldir /tmp/plugin /opt/kafka/plugins/kafka-connect-spooldir
ENV PATH=/opt/kafka/bin:$PATH
USER appuser
