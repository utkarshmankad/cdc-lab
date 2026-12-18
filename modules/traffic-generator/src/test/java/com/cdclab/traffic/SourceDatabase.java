package com.cdclab.traffic;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.MountableFile;

/** postgres-source with the project's own roles and tables. */
final class SourceDatabase implements AutoCloseable {
  static final String PASSWORD = "test-local";

  private final GenericContainer<?> postgres =
      new GenericContainer<>(
              "postgres:16-alpine@sha256:38fc304aa5b136f221507ef048367b45c83eb46f171b72bb944de128966a79d6")
          .withCommand("postgres", "-c", "wal_level=logical")
          .withEnv("POSTGRES_DB", "retail")
          .withEnv("POSTGRES_PASSWORD", PASSWORD)
          .withEnv("CDC_SOURCE_DB_PASSWORD", PASSWORD)
          .withEnv("CDC_SLOT_ADMIN_PASSWORD", "test-slot")
          .withEnv("CDC_SIGNAL_WRITER_PASSWORD", PASSWORD)
          .withEnv("CDC_TRAFFIC_GEN_PASSWORD", PASSWORD)
          .withEnv("CDC_SCHEMA_EVOLVER_PASSWORD", PASSWORD)
          .withEnv("CDC_PG_EXPORTER_PASSWORD", PASSWORD)
          .withCopyFileToContainer(
              MountableFile.forHostPath(
                  Path.of("../../infra/postgres-source").toAbsolutePath().normalize()),
              "/docker-entrypoint-initdb.d/")
          .withExposedPorts(5432)
          .waitingFor(
              // The image restarts PostgreSQL after its init scripts; the port opens before the
              // final server accepts connections ("the database system is starting up").
              Wait.forLogMessage(".*database system is ready to accept connections.*", 2)
                  .withStartupTimeout(Duration.ofMinutes(2)));

  SourceDatabase() {
    postgres.start();
  }

  String url() {
    return "jdbc:postgresql://"
        + postgres.getHost()
        + ":"
        + postgres.getMappedPort(5432)
        + "/retail";
  }

  Connection connect(String role) throws SQLException {
    return DriverManager.getConnection(url(), role, PASSWORD);
  }

  @Override
  public void close() {
    postgres.stop();
  }
}
