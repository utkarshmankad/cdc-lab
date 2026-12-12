package com.cdclab.sink.lakehouse;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.rest.RESTCatalog;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/**
 * Bootstraps the lakehouse twice against the real storage tier of docker-compose.yml (plan.md
 * M04.4): postgres-control-plane with its init script, MinIO with the minio-bootstrap script, and
 * the iceberg-rest image built from infra/iceberg-rest. Image pins come from docker-compose.yml so
 * the test always exercises what Compose runs.
 *
 * <p>The containers talk over the default bridge network by IP address, so the test needs no
 * user-defined Docker network.
 */
class LakehouseBootstrapIT {

  private static final Path REPO = Path.of("").toAbsolutePath().resolve("../..").normalize();
  private static final String CATALOG_DB_PASSWORD = "it-catalog-password";
  private static final String MINIO_ROOT_PASSWORD = "it-root-password";
  private static final String CATALOG_S3_SECRET = "it-catalog-secret";

  private static GenericContainer<?> postgres;
  private static GenericContainer<?> minio;
  private static GenericContainer<?> rest;
  private static String restUri;

  @BeforeAll
  static void startStorageTier() throws IOException {
    String compose = Files.readString(REPO.resolve("docker-compose.yml"));

    postgres =
        new GenericContainer<>(DockerImageName.parse(image(compose, "postgres-control-plane")))
            .withEnv("POSTGRES_DB", "control_plane")
            .withEnv("POSTGRES_USER", "postgres")
            .withEnv("POSTGRES_PASSWORD", "it-admin-password")
            .withEnv("POSTGRES_INITDB_ARGS", "--auth-host=scram-sha-256")
            .withEnv("ICEBERG_CATALOG_DB_PASSWORD", CATALOG_DB_PASSWORD)
            .withCopyFileToContainer(
                MountableFile.forHostPath(
                    REPO.resolve("infra/postgres-control-plane/01-databases.sh"), 0755),
                "/docker-entrypoint-initdb.d/01-databases.sh")
            .waitingFor(
                Wait.forLogMessage(".*database system is ready to accept connections.*", 2)
                    .withStartupTimeout(Duration.ofMinutes(2)));
    postgres.start();

    minio =
        new GenericContainer<>(DockerImageName.parse(image(compose, "minio")))
            .withCommand("server", "/data", "--address", ":9000")
            .withEnv("MINIO_ROOT_USER", "it-root")
            .withEnv("MINIO_ROOT_PASSWORD", MINIO_ROOT_PASSWORD)
            .withExposedPorts(9000)
            .waitingFor(Wait.forHttp("/minio/health/ready").forPort(9000));
    minio.start();

    // The bootstrap script must be idempotent: run it twice.
    runMinioBootstrap(compose);
    runMinioBootstrap(compose);

    rest =
        new GenericContainer<>(
                new ImageFromDockerfile("cdc-lab/iceberg-rest", false)
                    .withFileFromPath(".", REPO.resolve("infra/iceberg-rest")))
            .withEnv(
                "JAVA_OPTS",
                "-Xms96m -Xmx160m -XX:MaxMetaspaceSize=64m -XX:+ExitOnOutOfMemoryError"
                    + " -XX:+UseG1GC")
            .withEnv("CATALOG_CATALOG__IMPL", "org.apache.iceberg.jdbc.JdbcCatalog")
            .withEnv("CATALOG_URI", "jdbc:postgresql://" + ip(postgres) + ":5432/iceberg_catalog")
            .withEnv("CATALOG_JDBC_USER", "iceberg_catalog_user")
            .withEnv("CATALOG_JDBC_PASSWORD", CATALOG_DB_PASSWORD)
            .withEnv("CATALOG_JDBC_SCHEMA__VERSION", "V1")
            .withEnv("CATALOG_WAREHOUSE", "s3://cdc-lakehouse/warehouse")
            .withEnv("CATALOG_IO__IMPL", "org.apache.iceberg.aws.s3.S3FileIO")
            .withEnv("CATALOG_S3_ENDPOINT", "http://" + ip(minio) + ":9000")
            .withEnv("CATALOG_S3_PATH__STYLE__ACCESS", "true")
            .withEnv("CATALOG_S3_ACCESS__KEY__ID", "iceberg_rest_catalog")
            .withEnv("CATALOG_S3_SECRET__ACCESS__KEY", CATALOG_S3_SECRET)
            .withEnv("CATALOG_CLIENT_REGION", "us-east-1")
            .withEnv("AWS_REGION", "us-east-1")
            .withExposedPorts(8181)
            .waitingFor(
                Wait.forHttp("/v1/config").forPort(8181).withStartupTimeout(Duration.ofMinutes(5)));
    rest.start();
    restUri = "http://" + rest.getHost() + ":" + rest.getMappedPort(8181);
  }

  @AfterAll
  static void stopStorageTier() {
    for (GenericContainer<?> container : new GenericContainer<?>[] {rest, minio, postgres}) {
      if (container != null) {
        container.stop();
      }
    }
  }

  @Test
  void bootstrapIsIdempotentAgainstTheRealCatalog() throws IOException {
    ByteArrayOutputStream first = new ByteArrayOutputStream();
    assertThat(bootstrap(first)).isZero();
    assertThat(first.toString(StandardCharsets.UTF_8))
        .contains("10 table(s) created, 0 already present");

    Map<String, String> metadataAfterFirstRun = metadataLocations();

    ByteArrayOutputStream second = new ByteArrayOutputStream();
    assertThat(bootstrap(second)).isZero();
    assertThat(second.toString(StandardCharsets.UTF_8))
        .contains("0 table(s) created, 10 already present and verified");
    assertThat(metadataLocations()).isEqualTo(metadataAfterFirstRun);

    try (RESTCatalog catalog = LakehouseBootstrapMain.restCatalog(Map.of("uri", restUri))) {
      for (TableDefinition definition : LakehouseTables.all()) {
        Table table = catalog.loadTable(definition.identifier());
        assertThat(table.schema().sameSchema(definition.schema()))
            .as(definition.identifier().toString())
            .isTrue();
        assertThat(table.spec().compatibleWith(definition.spec())).isTrue();
        assertThat(((HasTableOperations) table).operations().current().formatVersion())
            .isEqualTo(2);
        assertThat(table.location())
            .isEqualTo(
                "s3://cdc-lakehouse/warehouse/"
                    + definition.identifier().namespace()
                    + "/"
                    + definition.identifier().name());
        assertThat(table.currentSnapshot()).isNull();
      }
    }

    assertThat(rest.getLogs())
        .doesNotContain(CATALOG_DB_PASSWORD)
        .doesNotContain(CATALOG_S3_SECRET);
  }

  private static int bootstrap(ByteArrayOutputStream out) {
    ByteArrayOutputStream err = new ByteArrayOutputStream();
    int code =
        LakehouseBootstrapMain.run(
            Map.of("ICEBERG_REST_URI", restUri),
            LakehouseBootstrapMain::restCatalog,
            new PrintStream(out, true, StandardCharsets.UTF_8),
            new PrintStream(err, true, StandardCharsets.UTF_8));
    assertThat(err.toString(StandardCharsets.UTF_8)).isEmpty();
    return code;
  }

  private static Map<String, String> metadataLocations() throws IOException {
    try (RESTCatalog catalog = LakehouseBootstrapMain.restCatalog(Map.of("uri", restUri))) {
      Map<String, String> locations = new java.util.HashMap<>();
      for (TableDefinition definition : LakehouseTables.all()) {
        Table table = catalog.loadTable(definition.identifier());
        locations.put(
            definition.identifier().toString(),
            ((HasTableOperations) table).operations().current().metadataFileLocation());
      }
      return locations;
    }
  }

  private static void runMinioBootstrap(String compose) {
    try (GenericContainer<?> bootstrap =
        new GenericContainer<>(DockerImageName.parse(image(compose, "minio-bootstrap")))
            .withCreateContainerCmdModifier(
                cmd -> cmd.withEntrypoint("bash", "/opt/cdc-lab/bootstrap.sh"))
            .withCopyFileToContainer(
                MountableFile.forHostPath(REPO.resolve("infra/minio/bootstrap.sh"), 0755),
                "/opt/cdc-lab/bootstrap.sh")
            .withEnv("MINIO_ENDPOINT", "http://" + ip(minio) + ":9000")
            .withEnv("MINIO_ROOT_USER", "it-root")
            .withEnv("MINIO_ROOT_PASSWORD", MINIO_ROOT_PASSWORD)
            .withEnv("MINIO_SINK_SECRET", "it-sink-secret")
            .withEnv("MINIO_READONLY_SECRET", "it-readonly-secret")
            .withEnv("MINIO_CATALOG_SECRET", CATALOG_S3_SECRET)
            .withEnv("MC_CONFIG_DIR", "/tmp/mc")
            .withStartupCheckStrategy(
                new OneShotStartupCheckStrategy().withTimeout(Duration.ofMinutes(2)))) {
      bootstrap.start();
      assertThat(bootstrap.getLogs()).contains("bucket cdc-lakehouse and 3 service accounts ready");
    }
  }

  private static String ip(GenericContainer<?> container) {
    return container
        .getContainerInfo()
        .getNetworkSettings()
        .getNetworks()
        .get("bridge")
        .getIpAddress();
  }

  /** The image of a service in docker-compose.yml, so the test runs exactly the pinned image. */
  static String image(String compose, String service) {
    Matcher matcher =
        Pattern.compile(
                "(?m)^  " + Pattern.quote(service) + ":\\R(?:    .*\\R)*?    image: (\\S+)$")
            .matcher(compose);
    if (!matcher.find()) {
      throw new IllegalStateException("no image for service " + service + " in docker-compose.yml");
    }
    return matcher.group(1);
  }
}
