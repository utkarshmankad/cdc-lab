package com.cdclab.sink.lakehouse;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/**
 * The storage tier of docker-compose.yml for integration tests: postgres-control-plane with its
 * init script, MinIO with the minio-bootstrap script, and the iceberg-rest image built from
 * infra/iceberg-rest. Image pins come from docker-compose.yml, so tests exercise what Compose runs.
 *
 * <p>The containers talk over the default bridge network by IP address, so tests need no
 * user-defined Docker network.
 */
public final class StorageTier implements AutoCloseable {

  /** Secret of the {@code cdc_sink_rw} object-store account. */
  public static final String SINK_S3_SECRET = "it-sink-secret";

  /** Secret of the {@code iceberg_readonly} object-store account. */
  public static final String READONLY_S3_SECRET = "it-readonly-secret";

  /** Password of the catalog database role. */
  static final String CATALOG_DB_PASSWORD = "it-catalog-password";

  /** Secret of the {@code iceberg_rest_catalog} object-store account. */
  static final String CATALOG_S3_SECRET = "it-catalog-secret";

  private static final Path REPO = Path.of("").toAbsolutePath().resolve("../..").normalize();
  private static final String MINIO_ROOT_PASSWORD = "it-root-password";
  private static final String METRICS_TOKEN_DIR = "/home/nonroot";

  private GenericContainer<?> postgres;
  private GenericContainer<?> minio;
  private GenericContainer<?> rest;
  private String metricsToken;

  /**
   * Starts the tier.
   *
   * @return the running tier
   * @throws IOException if docker-compose.yml cannot be read
   */
  public static StorageTier start() throws IOException {
    StorageTier tier = new StorageTier();
    try {
      tier.startContainers();
      return tier;
    } catch (IOException | RuntimeException failure) {
      tier.close();
      throw failure;
    }
  }

  private void startContainers() throws IOException {
    String compose = compose();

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
        restImage()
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
  }

  /**
   * The REST catalog, as reached from the test JVM.
   *
   * @return base URI
   */
  public URI restUri() {
    return mapped(rest, 8181);
  }

  /**
   * The object store, as reached from the test JVM.
   *
   * @return endpoint
   */
  public URI s3Endpoint() {
    return mapped(minio, 9000);
  }

  /** The bearer token minio-bootstrap leaves for Prometheus. */
  String metricsToken() {
    return metricsToken;
  }

  String restLogs() {
    return rest.getLogs();
  }

  @Override
  public void close() {
    for (GenericContainer<?> container : new GenericContainer<?>[] {rest, minio, postgres}) {
      if (container != null) {
        container.stop();
      }
    }
  }

  /**
   * The text of docker-compose.yml.
   *
   * @return the file content
   * @throws IOException if it cannot be read
   */
  public static String compose() throws IOException {
    return Files.readString(REPO.resolve("docker-compose.yml"));
  }

  /**
   * Builds infra/iceberg-rest, or uses the image named by {@code CDC_IT_ICEBERG_REST_IMAGE} where
   * the Docker daemon cannot resolve Maven Central during a build.
   */
  private static GenericContainer<?> restImage() {
    String prebuilt = System.getenv("CDC_IT_ICEBERG_REST_IMAGE");
    return prebuilt == null
        ? new GenericContainer<>(
            new ImageFromDockerfile("cdc-lab/iceberg-rest", false)
                .withFileFromPath(".", REPO.resolve("infra/iceberg-rest")))
        : new GenericContainer<>(DockerImageName.parse(prebuilt));
  }

  private static URI mapped(GenericContainer<?> container, int port) {
    return URI.create("http://" + container.getHost() + ":" + container.getMappedPort(port));
  }

  private void runMinioBootstrap(String compose) {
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
            .withEnv("MINIO_SINK_SECRET", SINK_S3_SECRET)
            .withEnv("MINIO_READONLY_SECRET", READONLY_S3_SECRET)
            .withEnv("MINIO_CATALOG_SECRET", CATALOG_S3_SECRET)
            .withEnv("MINIO_METRICS_SECRET", "it-metrics-secret")
            .withEnv("MINIO_METRICS_TOKEN_DIR", METRICS_TOKEN_DIR)
            .withEnv("MC_CONFIG_DIR", "/tmp/mc")
            .withStartupCheckStrategy(
                new OneShotStartupCheckStrategy().withTimeout(Duration.ofMinutes(2)))) {
      bootstrap.start();
      metricsToken =
          bootstrap.copyFileFromContainer(
              METRICS_TOKEN_DIR + "/minio-metrics-token",
              stream -> new String(stream.readAllBytes(), StandardCharsets.UTF_8));
      assertThat(bootstrap.getLogs())
          .contains("bucket cdc-lakehouse, 4 service accounts and the metrics token ready")
          .doesNotContain(metricsToken);
    }
  }

  /**
   * A container's address on the default bridge network.
   *
   * @param container a running container
   * @return its IP address
   */
  public static String ip(GenericContainer<?> container) {
    return container
        .getContainerInfo()
        .getNetworkSettings()
        .getNetworks()
        .get("bridge")
        .getIpAddress();
  }

  /**
   * The pinned image of a service.
   *
   * @param compose docker-compose.yml text
   * @param service service name, or the name of a shared {@code x-} block
   * @return the image reference
   */
  public static String image(String compose, String service) {
    // Services are indented by two spaces; shared "x-..." blocks start in the first column.
    String indent = service.startsWith("x-") ? "" : "  ";
    Matcher matcher =
        Pattern.compile(
                "(?m)^"
                    + indent
                    + Pattern.quote(service)
                    + ":(?: &\\S+)?\\R(?:"
                    + indent
                    + "  .*\\R)*?"
                    + indent
                    + "  image: (\\S+)$")
            .matcher(compose);
    if (!matcher.find()) {
      throw new IllegalStateException("no image for service " + service + " in docker-compose.yml");
    }
    return matcher.group(1);
  }
}
