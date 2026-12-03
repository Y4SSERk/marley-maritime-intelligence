# One image for the whole Kafka side: broker (KRaft), topic setup, Kafka Connect and connector registration.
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

FROM apache/kafka:3.9.1
USER root
# curl + jq: Connect healthcheck and connector registration. The data dir is created here so a new
# named volume inherits appuser ownership.
RUN apk add --no-cache curl jq \
 && mkdir -p /var/lib/kafka/data \
 && chown appuser:appuser /var/lib/kafka/data
COPY --from=jdbc /tmp/plugin /opt/kafka/plugins/kafka-connect-jdbc
ENV PATH=/opt/kafka/bin:$PATH
USER appuser
