package com.cdclab.traffic;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.MountableFile;

class WorkloadIT {
  @Test
  void concurrentOrdersAndPairedMarkdownsCommitAsTrafficRole() throws Exception {
    try (var pg =
        new GenericContainer<>(
                "postgres:16-alpine@sha256:38fc304aa5b136f221507ef048367b45c83eb46f171b72bb944de128966a79d6")
            .withCommand("postgres", "-c", "wal_level=logical")
            .withEnv("POSTGRES_DB", "retail")
            .withEnv("POSTGRES_PASSWORD", "test-local")
            .withEnv("CDC_SOURCE_DB_PASSWORD", "test-local")
            .withEnv("CDC_SLOT_ADMIN_PASSWORD", "test-slot")
            .withEnv("CDC_SIGNAL_WRITER_PASSWORD", "test-local")
            .withEnv("CDC_TRAFFIC_GEN_PASSWORD", "test-local")
            .withEnv("CDC_SCHEMA_EVOLVER_PASSWORD", "test-local")
            .withEnv("CDC_PG_EXPORTER_PASSWORD", "test-local")
            .withCopyFileToContainer(
                MountableFile.forHostPath(
                    Path.of("../../infra/postgres-source").toAbsolutePath().normalize()),
                "/docker-entrypoint-initdb.d/")
            .withExposedPorts(5432)
            .waitingFor(Wait.forListeningPort())) {
      pg.start();
      String url = "jdbc:postgresql://" + pg.getHost() + ":" + pg.getMappedPort(5432) + "/retail";
      try (var db = DriverManager.getConnection(url, "traffic_gen_user", "test-local");
          var lane1 = DriverManager.getConnection(url, "traffic_gen_user", "test-local");
          var lane2 = DriverManager.getConnection(url, "traffic_gen_user", "test-local");
          var pool = Executors.newFixedThreadPool(3)) {
        var run = new Workload(new RetailWorkloadModel(17), db, lane1, lane2, pool);
        run.launch(128);
        run.launch(500);
        var mix = new RetailWorkloadModel.Mix(2, 120, 10, 15);
        long start = System.nanoTime();
        assertThat(run.play(mix, start)).isEqualTo(120);
        assertThat(System.nanoTime() - start)
            .isGreaterThanOrEqualTo(Duration.ofSeconds(2).toNanos());
        try (var stmt = db.createStatement();
            var rows =
                stmt.executeQuery(
                    """
                    SELECT count(*),sum(stock_qty),sum(10000-price_cents),
                      (SELECT count(*) FROM orders JOIN order_items USING(order_id) WHERE total_cents=unit_price_cents),
                      (SELECT count(*) FROM price_changes WHERE new_price_cents=old_price_cents-1)
                    FROM products
                    """)) {
          assertThat(rows.next()).isTrue();
          assertThat(rows.getInt(1)).isEqualTo(628);
          assertThat(rows.getInt(2)).isEqualTo(62812);
          assertThat(rows.getInt(3)).isEqualTo(9);
          assertThat(rows.getInt(4)).isEqualTo(45);
          assertThat(rows.getInt(5)).isEqualTo(9);
        }
        assertThatThrownBy(() -> run.play(mix, start)).isInstanceOf(IllegalStateException.class);
        var invalid = new RetailWriter(db);
        invalid.catalog(new RetailWorkloadModel(99).product(0));
        assertThatThrownBy(invalid::flush).isInstanceOf(SQLException.class);
      }
      Generator.run(
          url,
          "test-local",
          new RetailWorkloadModel.Mix(2, 120, 10, 15),
          new RetailWorkloadModel.Mix(1, 300, 0, 40),
          new RetailWorkloadModel.Mix(4, 120, 10, 15));
    }
  }
}
