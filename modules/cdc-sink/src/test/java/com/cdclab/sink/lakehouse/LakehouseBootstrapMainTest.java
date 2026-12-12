package com.cdclab.sink.lakehouse;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

class LakehouseBootstrapMainTest {

  private final ByteArrayOutputStream out = new ByteArrayOutputStream();
  private final ByteArrayOutputStream err = new ByteArrayOutputStream();

  @Test
  void createsThenVerifiesThroughTheDefaultUri() {
    InMemoryCatalog shared = sharedCatalog();
    Map<String, String> seen = new HashMap<>();
    Function<Map<String, String>, InMemoryCatalog> factory =
        properties -> {
          seen.putAll(properties);
          return new UnclosableCatalog(shared);
        };

    assertThat(run(Map.of(), factory)).isZero();
    assertThat(text(out)).contains("10 table(s) created, 0 already present");
    assertThat(text(out)).contains("  created retail_silver.cdc_heartbeat");
    assertThat(seen).containsEntry("uri", LakehouseBootstrapMain.DEFAULT_URI);

    out.reset();
    assertThat(run(Map.of("ICEBERG_REST_URI", "https://catalog.example.org:8443"), factory))
        .isZero();
    assertThat(text(out)).contains("0 table(s) created, 10 already present and verified");
    assertThat(seen).containsEntry("uri", "https://catalog.example.org:8443");
    assertThat(text(err)).isEmpty();
  }

  @Test
  void invalidUrisAreConfigurationErrors() {
    for (String uri :
        List.of("not a uri", "ftp://iceberg-rest:21", "http:///no-host", "relative")) {
      err.reset();
      assertThat(run(Map.of("ICEBERG_REST_URI", uri), properties -> sharedCatalog()))
          .as(uri)
          .isEqualTo(2);
      assertThat(text(err)).as(uri).startsWith("lakehouse-bootstrap: ICEBERG_REST_URI");
    }
  }

  @Test
  void layoutDriftFailsWithTheProblems() {
    InMemoryCatalog shared = sharedCatalog();
    Schema wrong = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    shared.createNamespace(LakehouseTables.SILVER);
    shared.createTable(
        TableIdentifier.of(LakehouseTables.SILVER, "cdc_heartbeat"),
        wrong,
        PartitionSpec.unpartitioned(),
        Map.of("format-version", "2"));

    assertThat(run(Map.of(), properties -> new UnclosableCatalog(shared))).isEqualTo(1);
    assertThat(text(err))
        .startsWith("lakehouse-bootstrap: lakehouse layout drift:")
        .contains("retail_silver.cdc_heartbeat: column 1:id int required is 1:id long required");
  }

  @Test
  void catalogFailuresAreReported() {
    assertThat(
            run(
                Map.of(),
                properties -> {
                  throw new IllegalStateException("catalog unreachable");
                }))
        .isEqualTo(1);
    assertThat(text(err))
        .isEqualTo("lakehouse-bootstrap: IllegalStateException: catalog unreachable\n");

    err.reset();
    assertThat(
            run(
                Map.of(),
                properties -> {
                  throw new IllegalStateException();
                }))
        .isEqualTo(1);
    assertThat(text(err)).contains("(no message)");
  }

  @Test
  void aCloseFailureIsReported() {
    InMemoryCatalog shared = sharedCatalog();
    assertThat(run(Map.of(), properties -> new FailingCloseCatalog(shared))).isEqualTo(1);
    assertThat(text(err)).contains("closing the catalog failed: disk gone");
  }

  @Test
  void anUnreachableRestCatalogFailsCleanly() {
    int code =
        LakehouseBootstrapMain.run(
            Map.of("ICEBERG_REST_URI", "http://127.0.0.1:1"),
            LakehouseBootstrapMain::restCatalog,
            new PrintStream(out, true, StandardCharsets.UTF_8),
            new PrintStream(err, true, StandardCharsets.UTF_8));
    assertThat(code).isEqualTo(1);
    assertThat(text(err)).startsWith("lakehouse-bootstrap: ");
  }

  private int run(Map<String, String> env, Function<Map<String, String>, InMemoryCatalog> factory) {
    return LakehouseBootstrapMain.run(
        env,
        factory,
        new PrintStream(out, true, StandardCharsets.UTF_8),
        new PrintStream(err, true, StandardCharsets.UTF_8));
  }

  private static String text(ByteArrayOutputStream stream) {
    return stream.toString(StandardCharsets.UTF_8);
  }

  private static InMemoryCatalog sharedCatalog() {
    InMemoryCatalog catalog = new InMemoryCatalog();
    catalog.initialize("test", Map.of());
    return catalog;
  }

  /** Delegates to a shared in-memory catalog and keeps it open across runs. */
  private static class UnclosableCatalog extends InMemoryCatalog {
    private final InMemoryCatalog delegate;

    UnclosableCatalog(InMemoryCatalog delegate) {
      this.delegate = delegate;
    }

    @Override
    public boolean namespaceExists(org.apache.iceberg.catalog.Namespace namespace) {
      return delegate.namespaceExists(namespace);
    }

    @Override
    public void createNamespace(
        org.apache.iceberg.catalog.Namespace namespace, Map<String, String> metadata) {
      delegate.createNamespace(namespace, metadata);
    }

    @Override
    public boolean tableExists(TableIdentifier identifier) {
      return delegate.tableExists(identifier);
    }

    @Override
    public org.apache.iceberg.Table createTable(
        TableIdentifier identifier,
        Schema schema,
        PartitionSpec spec,
        Map<String, String> properties) {
      return delegate.createTable(identifier, schema, spec, properties);
    }

    @Override
    public org.apache.iceberg.Table loadTable(TableIdentifier identifier) {
      return delegate.loadTable(identifier);
    }

    @Override
    public void close() throws IOException {
      // the shared catalog outlives a single run
    }
  }

  private static final class FailingCloseCatalog extends UnclosableCatalog {
    FailingCloseCatalog(InMemoryCatalog delegate) {
      super(delegate);
    }

    @Override
    public void close() throws IOException {
      throw new IOException("disk gone");
    }
  }
}
