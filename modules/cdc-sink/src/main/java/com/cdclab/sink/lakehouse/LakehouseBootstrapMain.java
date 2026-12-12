package com.cdclab.sink.lakehouse;

import java.io.Closeable;
import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.rest.RESTCatalog;

/**
 * Command-line entry point: bootstraps the lakehouse through the Iceberg REST catalog.
 *
 * <p>Environment:
 *
 * <ul>
 *   <li>{@code ICEBERG_REST_URI} (default {@code http://iceberg-rest:8181}): REST catalog base URI,
 *       {@code http} or {@code https} only.
 * </ul>
 *
 * <p>Exit codes: 0 success, 1 layout drift or catalog failure, 2 invalid configuration. The REST
 * catalog server writes table metadata with its own object-store account, so this client needs no
 * object-store credentials.
 */
public final class LakehouseBootstrapMain {

  /** Default REST catalog URI on the Compose network. */
  public static final String DEFAULT_URI = "http://iceberg-rest:8181";

  private static final String CATALOG_NAME = "lakehouse";

  private LakehouseBootstrapMain() {}

  /**
   * Runs the bootstrap against the catalog named by the process environment.
   *
   * @param args ignored
   */
  public static void main(String[] args) {
    PrintStream out = new PrintStream(System.out, true, StandardCharsets.UTF_8);
    PrintStream err = new PrintStream(System.err, true, StandardCharsets.UTF_8);
    int code = run(System.getenv(), LakehouseBootstrapMain::restCatalog, out, err);
    if (code != 0) {
      System.exit(code);
    }
  }

  /**
   * Runs the bootstrap.
   *
   * @param env configuration variables
   * @param catalogFactory builds an initialised catalog from its properties
   * @param <C> catalog type
   * @param out receives the summary
   * @param err receives errors
   * @return the process exit code
   */
  static <C extends Catalog & SupportsNamespaces & Closeable> int run(
      Map<String, String> env,
      Function<Map<String, String>, C> catalogFactory,
      PrintStream out,
      PrintStream err) {
    Objects.requireNonNull(env, "env");
    Objects.requireNonNull(catalogFactory, "catalogFactory");
    String uri = env.getOrDefault("ICEBERG_REST_URI", DEFAULT_URI);
    try {
      validateUri(uri);
    } catch (IllegalArgumentException invalid) {
      err.println("lakehouse-bootstrap: " + invalid.getMessage());
      return 2;
    }
    Map<String, String> properties = new HashMap<>();
    properties.put(CatalogProperties.URI, uri);
    try (C catalog = catalogFactory.apply(properties)) {
      BootstrapReport report = new LakehouseBootstrap().bootstrap(catalog);
      out.println(
          "lakehouse-bootstrap: "
              + report.created().size()
              + " table(s) created, "
              + report.alreadyPresent().size()
              + " already present and verified");
      report.created().forEach(table -> out.println("  created " + table));
      return 0;
    } catch (LakehouseLayoutException drift) {
      err.println("lakehouse-bootstrap: " + drift.getMessage());
      return 1;
    } catch (IOException closeFailure) {
      err.println("lakehouse-bootstrap: closing the catalog failed: " + closeFailure.getMessage());
      return 1;
    } catch (RuntimeException failure) {
      err.println(
          "lakehouse-bootstrap: " + failure.getClass().getSimpleName() + ": " + message(failure));
      return 1;
    }
  }

  /**
   * Builds and initialises a REST catalog client.
   *
   * @param properties catalog properties, at least {@code uri}
   * @return the initialised catalog
   */
  public static RESTCatalog restCatalog(Map<String, String> properties) {
    RESTCatalog catalog = new RESTCatalog();
    try {
      catalog.initialize(CATALOG_NAME, properties);
      return catalog;
    } catch (RuntimeException failure) {
      IllegalStateException unavailable =
          new IllegalStateException("REST catalog unavailable: " + message(failure), failure);
      try {
        catalog.close();
      } catch (IOException closeFailure) {
        unavailable.addSuppressed(closeFailure);
      }
      throw unavailable;
    }
  }

  private static void validateUri(String value) {
    URI uri;
    try {
      uri = new URI(value);
    } catch (URISyntaxException malformed) {
      throw new IllegalArgumentException("ICEBERG_REST_URI is not a valid URI", malformed);
    }
    String scheme = uri.getScheme();
    if (!"http".equals(scheme) && !"https".equals(scheme) || uri.getHost() == null) {
      throw new IllegalArgumentException("ICEBERG_REST_URI must be an http(s) URL with a host");
    }
  }

  private static String message(RuntimeException failure) {
    return failure.getMessage() == null ? "(no message)" : failure.getMessage();
  }
}
