package com.cdclab.traffic;

import com.cdclab.observability.LogSanitizer;
import java.io.IOException;
import java.net.URI;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;

/**
 * {@code traffic-generator schema-evolve}: adds {@code products.category} without stopping the
 * stream (architecture.md section 6.2). The lakehouse is expanded first, then the API must accept
 * the Avro schema that will result, and only then the source table changes. Every step is skipped
 * if it is already done, so a run that stopped halfway can be repeated.
 */
public final class SchemaEvolve {
  static final String COLUMN = "category";
  static final String SUBJECT = "cdc.public.products-value";
  static final TableIdentifier SILVER = TableIdentifier.of("retail_silver", "products");
  private static final String SOURCE_TYPE = "character varying(64)";
  private static final String LOCK_NOT_AVAILABLE = "55P03";
  private static final int LOCK_ATTEMPTS = 20;

  /** Where the services are. */
  record Endpoints(String source, URI catalog, URI registry, URI api, URI issuer) {}

  static Endpoints endpoints(Map<String, String> env) {
    return new Endpoints(
        env.getOrDefault("CDC_SOURCE_URL", Generator.SOURCE_URL),
        URI.create(env.getOrDefault("ICEBERG_REST_URI", "http://iceberg-rest:8181")),
        URI.create(env.getOrDefault("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")),
        URI.create("http://control-plane-api:8080"),
        URI.create("http://oauth2-server:8085/default/token"));
  }

  private SchemaEvolve() {}

  public static void main(String[] args) {
    try {
      run(
          endpoints(System.getenv()),
          System.getenv("CDC_SCHEMA_EVOLVER_PASSWORD"),
          System.getenv("CDC_OPERATOR_CLIENT_SECRET"));
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      System.exit(1);
    } catch (IOException | SQLException | RuntimeException failure) {
      System.err.println("schema-evolve: " + LogSanitizer.sanitize(failure.toString()));
      System.exit(1);
    }
  }

  static void run(Endpoints at, String password, String clientSecret)
      throws IOException, SQLException, InterruptedException {
    try (var catalog = new RESTCatalog()) {
      // The catalog server writes the metadata; this client opens no file of the table.
      catalog.initialize(
          "lakehouse",
          Map.of(
              CatalogProperties.URI,
              at.catalog().toString(),
              CatalogProperties.FILE_IO_IMPL,
              InMemoryFileIO.class.getName()));
      System.out.println("LAKEHOUSE " + outcome(expandLakehouse(catalog)));
    }
    var gate = new CompatibilityGate(at.registry(), at.api(), at.issuer(), clientSecret);
    System.out.println("COMPATIBLE " + gate.check(SUBJECT, COLUMN));
    try (var source = DriverManager.getConnection(at.source(), "schema_evolver", password)) {
      System.out.println("SOURCE " + outcome(alterSource(source)));
    }
  }

  private static String outcome(boolean added) {
    return added ? "added" : "present";
  }

  /** Adds the column to Silver. Bronze stores the row as JSON and needs no change. */
  static boolean expandLakehouse(Catalog catalog) {
    Table table = catalog.loadTable(SILVER);
    Types.NestedField existing = table.schema().findField(COLUMN);
    if (existing == null) {
      table.updateSchema().addColumn(COLUMN, Types.StringType.get()).commit();
      return true;
    }
    if (existing.isRequired() || !existing.type().equals(Types.StringType.get())) {
      throw new IllegalStateException(SILVER + " already has another column " + COLUMN);
    }
    return false;
  }

  /**
   * Adds the column to the source. ALTER TABLE needs an exclusive lock, and every writer queues
   * behind it while it waits for one, so it waits only briefly and tries again.
   */
  static boolean alterSource(Connection source) throws SQLException, InterruptedException {
    try (var statement = source.createStatement()) {
      try (var column =
          statement.executeQuery(
              """
              SELECT format_type(atttypid, atttypmod) FROM pg_attribute
              WHERE attrelid='public.products'::regclass AND attname='category' AND NOT attisdropped
              """)) {
        if (column.next()) {
          if (!SOURCE_TYPE.equals(column.getString(1))) {
            throw new IllegalStateException("products already has another column " + COLUMN);
          }
          return false;
        }
      }
      statement.execute("SET lock_timeout='300ms'");
      for (int attempt = 1; ; attempt++) {
        try {
          statement.execute("ALTER TABLE public.products ADD COLUMN category VARCHAR(64)");
          return true;
        } catch (SQLException failure) {
          if (!LOCK_NOT_AVAILABLE.equals(failure.getSQLState()) || attempt == LOCK_ATTEMPTS) {
            throw failure;
          }
          Thread.sleep(200);
        }
      }
    }
  }
}
