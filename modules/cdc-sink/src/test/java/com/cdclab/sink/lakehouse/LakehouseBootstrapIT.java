package com.cdclab.sink.lakehouse;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.rest.RESTCatalog;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Bootstraps the lakehouse twice against the real storage tier of docker-compose.yml (plan.md
 * M04.4, {@link StorageTier}).
 */
class LakehouseBootstrapIT {

  private static StorageTier storage;
  private static String restUri;

  @BeforeAll
  static void startStorageTier() throws IOException {
    storage = StorageTier.start();
    restUri = storage.restUri().toString();
  }

  @AfterAll
  static void stopStorageTier() {
    if (storage != null) {
      storage.close();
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

    assertThat(storage.restLogs())
        .doesNotContain(StorageTier.CATALOG_DB_PASSWORD)
        .doesNotContain(StorageTier.CATALOG_S3_SECRET);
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
}
