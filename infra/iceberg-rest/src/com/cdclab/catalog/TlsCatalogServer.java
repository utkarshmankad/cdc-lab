package com.cdclab.catalog;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import javax.net.ssl.SSLContext;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.rest.RESTCatalogAdapter;
import org.apache.iceberg.rest.RESTCatalogServlet;
import org.eclipse.jetty.ee10.servlet.ServletContextHandler;
import org.eclipse.jetty.ee10.servlet.ServletHolder;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.util.ssl.SslContextFactory;

/**
 * The catalog of {@link org.apache.iceberg.rest.RESTCatalogServer} behind TLS 1.3, which that server
 * does not offer. It reads the same CATALOG_* variables and takes its certificate from the key store
 * of the JVM (javax.net.ssl.keyStore). Nothing is logged about the configuration.
 */
public final class TlsCatalogServer {

  private static final int PORT = 8181;
  private static final String PREFIX = "CATALOG_";

  private TlsCatalogServer() {}

  public static void main(String[] args) throws Exception {
    Map<String, String> config = catalogConfig(System.getenv());
    // The name is part of the key of every table in the JDBC catalog: keep the upstream default.
    var catalog =
        CatalogUtil.buildIcebergCatalog(
            config.getOrDefault("catalog.name", "rest_backend"), config, new Configuration());

    var ssl = new SslContextFactory.Server();
    ssl.setSslContext(SSLContext.getDefault());
    ssl.setIncludeProtocols("TLSv1.3");
    var server = new Server();
    var connector = new ServerConnector(server, ssl);
    connector.setPort(PORT);
    server.addConnector(connector);

    var context = new ServletContextHandler();
    var servlet = new RESTCatalogServlet(new RESTCatalogAdapter(catalog));
    context.addServlet(new ServletHolder(servlet), "/*");
    server.setHandler(context);
    server.start();
    server.join();
  }

  /** CATALOG_IO__IMPL becomes io-impl and CATALOG_JDBC_USER becomes jdbc.user, as upstream. */
  private static Map<String, String> catalogConfig(Map<String, String> env) {
    Map<String, String> config = new HashMap<>();
    env.forEach(
        (name, value) -> {
          if (name.startsWith(PREFIX)) {
            String key = name.substring(PREFIX.length()).replace("__", "-").replace('_', '.');
            config.put(key.toLowerCase(Locale.ROOT), value);
          }
        });
    return config;
  }
}
