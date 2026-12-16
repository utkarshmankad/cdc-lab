package com.cdclab.traffic;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import org.apache.iceberg.Schema;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;

class SchemaEvolveIT {
  private static final String CHECK =
      "/api/v1/schemas/" + SchemaEvolve.SUBJECT + "/compatibility-check";

  @Test
  void altersTheSourceOnlyAfterTheLakehouseAndTheCompatibilityCheck() throws Exception {
    try (var source = new SourceDatabase();
        var rest = catalogServer();
        var stub = StubServices.accepting();
        var lakehouse = new RESTCatalog()) {
      rest.start();
      URI uri = URI.create("http://" + rest.getHost() + ":" + rest.getMappedPort(8181));
      lakehouse.initialize("test", Map.of("uri", uri.toString()));
      lakehouse.createNamespace(SchemaEvolve.SILVER.namespace());
      lakehouse.createTable(
          SchemaEvolve.SILVER,
          new Schema(Types.NestedField.required(1, "product_id", Types.StringType.get())));
      var at =
          new SchemaEvolve.Endpoints(
              source.url(), uri, stub.uri(""), stub.uri(""), stub.uri("/default/token"));

      stub.on(CHECK, 422, "{\"errorCode\":\"SCHEMA_INCOMPATIBLE\"}");
      assertThatThrownBy(() -> SchemaEvolve.run(at, SourceDatabase.PASSWORD, "synthetic"))
          .hasMessageContaining("SCHEMA_INCOMPATIBLE");
      try (var reader = source.connect("traffic_gen_user")) {
        assertThat(columns(reader)).hasSize(10).doesNotContain("category");
        // The expansion comes first, and an additional optional column is harmless.
        assertThat(lakehouse.loadTable(SchemaEvolve.SILVER).schema().findField("category"))
            .isNotNull();

        stub.on(CHECK, 200, "{\"compatibilityLevel\":\"FULL\",\"compatible\":true}");
        SchemaEvolve.run(at, SourceDatabase.PASSWORD, "synthetic");
        SchemaEvolve.run(at, SourceDatabase.PASSWORD, "synthetic");
        assertThat(columns(reader)).hasSize(11).endsWith("category");
        assertThat(lakehouse.loadTable(SchemaEvolve.SILVER).schema().columns()).hasSize(2);
      }
    }
  }

  @Test
  void waitsForWritersWithoutBlockingThem() throws Exception {
    try (var source = new SourceDatabase();
        var evolver = source.connect("schema_evolver");
        var writer = source.connect("traffic_gen_user");
        var pool = Executors.newSingleThreadExecutor()) {
      var locked = new CountDownLatch(1);
      var held =
          pool.submit(() -> {
            writer.setAutoCommit(false);
            try (var statement = writer.createStatement()) {
              statement.execute("LOCK TABLE products IN ROW EXCLUSIVE MODE");
              locked.countDown();
              Thread.sleep(1000);
              writer.commit();
            }
            return null;
          });
      locked.await();
      assertThat(SchemaEvolve.alterSource(evolver)).isTrue();
      held.get();
      assertThat(SchemaEvolve.alterSource(evolver)).isFalse();

      // The load role must not change the schema, and another column is not overwritten.
      try (var statement = evolver.createStatement()) {
        statement.execute("ALTER TABLE products DROP COLUMN category");
        writer.setAutoCommit(true);
        assertThatThrownBy(() -> SchemaEvolve.alterSource(writer)).isInstanceOf(SQLException.class);
        statement.execute("ALTER TABLE products ADD COLUMN category TEXT");
      }
      assertThatThrownBy(() -> SchemaEvolve.alterSource(evolver))
          .hasMessageContaining("another column category");
    }
  }

  private static List<String> columns(Connection source) throws SQLException {
    try (var columns = source.getMetaData().getColumns(null, "public", "products", null)) {
      var names = new ArrayList<String>();
      while (columns.next()) {
        names.add(columns.getString("COLUMN_NAME"));
      }
      return names;
    }
  }

  /** The project's REST catalog server on an in-memory catalog: no data file is involved. */
  private static GenericContainer<?> catalogServer() {
    String prebuilt = System.getenv("CDC_IT_ICEBERG_REST_IMAGE");
    var container =
        prebuilt == null
            ? new GenericContainer<>(
                new ImageFromDockerfile("cdc-lab/iceberg-rest", false)
                    .withFileFromPath(
                        ".", Path.of("../../infra/iceberg-rest").toAbsolutePath().normalize()))
            : new GenericContainer<>(prebuilt);
    return container
        .withEnv("JAVA_OPTS", "-Xmx160m")
        .withEnv("CATALOG_CATALOG__IMPL", "org.apache.iceberg.inmemory.InMemoryCatalog")
        .withExposedPorts(8181)
        .waitingFor(
            Wait.forHttp("/v1/config").forPort(8181).withStartupTimeout(Duration.ofMinutes(5)));
  }
}
