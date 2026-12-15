# cdc-sink: Kafka Avro consumer writing to the Iceberg lakehouse (plan.md M05.4).
#
# * The jar and its runtime classpath come from "mvn package" (target/ and target/lib), so the image
#   holds exactly what the CI build phases compiled, tested and scanned. Build it first:
#     ./mvnw -B -ntp -DskipTests package
# * The base image is pinned by digest. The process runs as a non-root user.
# * JVM flags come from JAVA_OPTS; the defaults are those of architecture.md section 7.
# * Port 8080 serves /metrics (Prometheus) and /health on cdc-net.

FROM eclipse-temurin:21-jre-alpine@sha256:5d7689f47d670aca766b9503a70bccc2d73b4eb9221ae8f714ae958313c4ce70

LABEL org.opencontainers.image.title="cdc-lab cdc-sink" \
      org.opencontainers.image.description="CDC sink: Debezium Avro events from Kafka to Apache Iceberg" \
      org.opencontainers.image.source="https://github.com/utkarshmankad/cdc-lab"

# Alpine security updates (Phase 12: no HIGH/CRITICAL finding with a fix available). gcompat lets
# the glibc-linked Parquet and Kafka compression libraries (zstd-jni, snappy-java) load on musl.
RUN apk upgrade --no-cache \
 && apk add --no-cache gcompat libstdc++ \
 && addgroup -S -g 10002 cdcsink \
 && adduser -S -D -H -u 10002 -G cdcsink cdcsink
COPY target/lib/ /opt/cdc-sink/lib/
COPY target/cdc-sink-*.jar /opt/cdc-sink/app/

USER 10002:10002
WORKDIR /opt/cdc-sink
EXPOSE 8080
ENV JAVA_OPTS="-Xms192m -Xmx256m -XX:MaxMetaspaceSize=96m -XX:ReservedCodeCacheSize=48m -XX:MaxDirectMemorySize=32m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC -Diceberg.worker.num-threads=2"
# JAVA_OPTS is split on spaces on purpose (one flag per word). exec makes the JVM PID 1, so SIGTERM
# reaches its signal handler and the batch in progress is committed before exit.
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -cp '/opt/cdc-sink/app/*:/opt/cdc-sink/lib/*' com.cdclab.sink.CdcSinkMain"]
