# Kafka Connect worker image for connect-1..3 (plan.md M03.2, architecture.md sections 2 and 5).
#
# * Base: Confluent Platform 7.9.11 cp-kafka-connect (Kafka 3.9, Java 17), pinned by its
#   multi-arch index digest, the same Platform patch as the M02 ZooKeeper/Kafka/Schema Registry images.
# * Debezium PostgreSQL connector 3.7.1.Final (latest stable at selection; supports Kafka Connect
#   3.1+ and PostgreSQL 16), downloaded from Maven Central and checked against its SHA-256 before use.
# * Confluent Avro converter: shipped in the base image under kafka-serde-tools; its jar is checked
#   against a pinned SHA-256 so a base-image change cannot silently swap it.
# * The plugin path holds only these two plugins, so the worker does not scan the rest of
#   /usr/share/java (keeps start-up and metaspace inside -XX:MaxMetaspaceSize=96m).
# * Phase 12 hardening (no HIGH/CRITICAL finding with a fix available, .github/ci-cd-rules.md):
#   - OS packages are updated from the UBI 8 repositories;
#   - Confluent components a Connect worker never loads (Control Center, ACL, telemetry, monitoring
#     interceptors, REST utils, Schema Registry server) are removed: they are neither on the
#     worker classpath nor on the plugin path, and they carried the vulnerable bundled libraries;
#   - Guava in the Avro converter plugin is replaced with 33.8.0-jre (+ failureaccess 1.0.3),
#     both SHA-256-verified;
#   - pip, which only vendors vulnerable copies of msgpack/urllib3/setuptools and is not used at
#     run time, is uninstalled.
#   docs/m03-source-connect.md records the findings and the verification.
# * Runs as the base image's non-root appuser (uid 1000).

FROM confluentinc/cp-kafka-connect:7.9.11@sha256:d942a9a33b49631bd24badf55443de48cabd2c9a32bde50238d332983b4192c2 AS fetch

ARG DEBEZIUM_VERSION=3.7.1.Final
ARG DEBEZIUM_SHA256=0b2ec2bb5b84dacf4501773aca754bba05c299ca2ae278985f1af260460af955
ARG GUAVA_VERSION=33.8.0-jre
ARG GUAVA_SHA256=97b79ec3f2c0a6313a0c2df51ce1abdf8907e6531803467b81efcaaf99b35161
# com.google.guava:failureaccess, the runtime dependency of Guava 33.8.0.
ARG GUAVA_FA_VERSION=1.0.3
ARG GUAVA_FA_SHA256=cbfc3906b19b8f55dd7cfd6dfe0aa4532e834250d7f080bd8d211a3e246b59cb

# Download stage only: the final image receives nothing from it but the verified files.
USER root
WORKDIR /tmp/fetch
RUN set -eu; \
    central=https://repo1.maven.org/maven2; \
    fetch() { curl -fsSL --retry 5 --proto '=https' --tlsv1.2 -o "$1" "$2" && echo "$3  $1" | sha256sum -c -; }; \
    fetch debezium.tar.gz \
      "$central/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz" \
      "$DEBEZIUM_SHA256"; \
    mkdir -p plugins jars; \
    tar -xzf debezium.tar.gz -C plugins --no-same-owner; \
    test -f "plugins/debezium-connector-postgres/debezium-connector-postgres-${DEBEZIUM_VERSION}.jar"; \
    fetch "jars/guava-${GUAVA_VERSION}.jar" \
      "$central/com/google/guava/guava/${GUAVA_VERSION}/guava-${GUAVA_VERSION}.jar" "$GUAVA_SHA256"; \
    fetch "jars/failureaccess-${GUAVA_FA_VERSION}.jar" \
      "$central/com/google/guava/failureaccess/${GUAVA_FA_VERSION}/failureaccess-${GUAVA_FA_VERSION}.jar" \
      "$GUAVA_FA_SHA256"

FROM confluentinc/cp-kafka-connect:7.9.11@sha256:d942a9a33b49631bd24badf55443de48cabd2c9a32bde50238d332983b4192c2

ARG AVRO_CONVERTER_JAR=kafka-connect-avro-converter-7.9.11.jar
ARG AVRO_CONVERTER_SHA256=a2f013cdb3a45c954fa9468c2775d1dc87c0c53e583d0eae89c58ae03b84cfab

LABEL org.opencontainers.image.title="cdc-lab kafka-connect" \
      org.opencontainers.image.description="Kafka Connect 3.9 (Confluent Platform 7.9.11) with Debezium PostgreSQL 3.7.1.Final and the Confluent Avro converter" \
      org.opencontainers.image.source="https://github.com/utkarshmankad/cdc-lab"

USER root
COPY --from=fetch /tmp/fetch/plugins/debezium-connector-postgres /opt/cdc-lab/connect-plugins/debezium-connector-postgres
COPY --from=fetch /tmp/fetch/jars/ /tmp/serde-jars/
RUN set -eu; \
    microdnf -y update --nodocs; \
    microdnf clean all; \
    serde=/opt/cdc-lab/connect-plugins/kafka-serde-tools; \
    echo "${AVRO_CONVERTER_SHA256}  /usr/share/java/kafka-serde-tools/${AVRO_CONVERTER_JAR}" | sha256sum -c -; \
    mv /usr/share/java/kafka-serde-tools "$serde"; \
    rm -f "$serde"/guava-32.0.1-jre.jar "$serde"/failureaccess-1.0.1.jar; \
    mv /tmp/serde-jars/*.jar "$serde"/; \
    rmdir /tmp/serde-jars; \
    rm -rf /usr/share/java/acl /usr/share/java/confluent-control-center /usr/share/java/confluent-telemetry \
           /usr/share/java/monitoring-interceptors /usr/share/java/rest-utils /usr/share/java/schema-registry; \
    python3 -m pip uninstall -y -q pip; \
    chown -R root:root /opt/cdc-lab; \
    chmod -R a+rX,go-w /opt/cdc-lab
USER appuser

ENV CONNECT_PLUGIN_PATH=/opt/cdc-lab/connect-plugins
