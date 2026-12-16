# Iceberg REST catalog server for iceberg-rest (plan.md M04.2, architecture.md sections 2 and 7).
#
# * Apache Iceberg 1.12.0 RESTCatalogServer, the same release as the sink's Iceberg BOM, backed by
#   the JDBC catalog in postgres-control-plane (database iceberg_catalog) and S3FileIO on MinIO.
# * Jars are resolved from Maven Central in a build stage with strict checksum verification
#   (mvn -C fails on any checksum mismatch); only the resolved runtime jars reach the final image.
# * Both base images are pinned by digest. The server runs as a non-root user.
# * JVM flags come from JAVA_OPTS (docker-compose.yml, architecture.md section 7).
# * The upstream server speaks only HTTP. src/ holds a launcher that serves the same catalog over
#   TLS 1.3; docker-compose.tls.yml selects it with REST_SERVER_CLASS.
# * Configuration uses the server's CATALOG_* environment convention: CATALOG_URI -> uri,
#   CATALOG_IO__IMPL -> io-impl ("__" becomes "-", "_" becomes ".").

FROM maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320 AS resolve

WORKDIR /build
COPY pom.xml ./
RUN mvn -B -ntp -C -q dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=/build/libs \
 && ls /build/libs | sort > /build/libs.txt
COPY src/ ./src/
RUN javac -Xlint:all,-processing,-classfile -Werror --release 21 -cp '/build/libs/*' -d /build/classes \
      src/com/cdclab/catalog/TlsCatalogServer.java

FROM eclipse-temurin:21-jre-alpine@sha256:5d7689f47d670aca766b9503a70bccc2d73b4eb9221ae8f714ae958313c4ce70

LABEL org.opencontainers.image.title="cdc-lab iceberg-rest" \
      org.opencontainers.image.description="Apache Iceberg 1.12.0 REST catalog server (JDBC catalog on PostgreSQL, S3FileIO)" \
      org.opencontainers.image.source="https://github.com/utkarshmankad/cdc-lab"

# Alpine security updates (Phase 12: no HIGH/CRITICAL finding with a fix available).
RUN apk upgrade --no-cache \
 && addgroup -S -g 10001 iceberg \
 && adduser -S -D -H -u 10001 -G iceberg iceberg
COPY --from=resolve /build/libs/ /opt/iceberg-rest/libs/
COPY --from=resolve /build/classes/ /opt/iceberg-rest/classes/
COPY --from=resolve /build/libs.txt /opt/iceberg-rest/libs.txt

USER 10001:10001
WORKDIR /opt/iceberg-rest
EXPOSE 8181
# JAVA_OPTS is split on spaces on purpose (one flag per word).
# RESTCatalogServer logs its full catalog property map at INFO on start-up, including
# jdbc.password and s3.secret-access-key. Its logger is fixed at WARN here (not overridable from
# JAVA_OPTS ordering) so credentials never reach container logs.
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -Dorg.slf4j.simpleLogger.log.org.apache.iceberg.rest.RESTCatalogServer=warn -cp '/opt/iceberg-rest/classes:/opt/iceberg-rest/libs/*' ${REST_SERVER_CLASS:-org.apache.iceberg.rest.RESTCatalogServer}"]
