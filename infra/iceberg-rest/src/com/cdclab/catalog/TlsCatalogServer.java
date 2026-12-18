package com.cdclab.catalog;

import jakarta.servlet.DispatcherType;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpFilter;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.security.cert.X509Certificate;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.net.ssl.SSLContext;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.rest.RESTCatalogAdapter;
import org.apache.iceberg.rest.RESTCatalogServlet;
import org.eclipse.jetty.ee10.servlet.FilterHolder;
import org.eclipse.jetty.ee10.servlet.ServletContextHandler;
import org.eclipse.jetty.ee10.servlet.ServletHolder;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.util.ssl.SslContextFactory;

/**
 * The catalog of {@link org.apache.iceberg.rest.RESTCatalogServer} behind TLS 1.3, which that server
 * does not offer. It reads the same CATALOG_* variables and takes its certificate from the key store
 * of the JVM (javax.net.ssl.keyStore). Nothing is logged about the configuration.
 *
 * <p>Anyone on the network may read, because the DuckDB checks cannot present a certificate. Changes
 * are accepted only from the services that write to the lakehouse.
 */
public final class TlsCatalogServer {

  private static final int PORT = 8181;
  private static final String PREFIX = "CATALOG_";
  private static final Set<String> READS = Set.of("GET", "HEAD");
  private static final Set<String> WRITERS = Set.of("CN=cdc-sink", "CN=traffic-generator");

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
    ssl.setWantClientAuth(true);
    var server = new Server();
    var connector = new ServerConnector(server, ssl);
    connector.setPort(PORT);
    server.addConnector(connector);

    var context = new ServletContextHandler();
    var servlet = new RESTCatalogServlet(new RESTCatalogAdapter(catalog));
    context.addServlet(new ServletHolder(servlet), "/*");
    context.addFilter(
        new FilterHolder(new WritersOnly()), "/*", EnumSet.of(DispatcherType.REQUEST));
    server.setHandler(context);
    server.start();
    server.join();
  }

  /** Refuses a change that does not come with the certificate of a writer. */
  private static final class WritersOnly extends HttpFilter {
    private static final long serialVersionUID = 1L;

    @Override
    protected void doFilter(
        HttpServletRequest request, HttpServletResponse response, FilterChain chain)
        throws IOException, ServletException {
      if (READS.contains(request.getMethod()) || isWriter(request)) {
        chain.doFilter(request, response);
      } else {
        response.sendError(HttpServletResponse.SC_FORBIDDEN);
      }
    }

    private static boolean isWriter(HttpServletRequest request) {
      var chain =
          (X509Certificate[]) request.getAttribute("jakarta.servlet.request.X509Certificate");
      return chain != null
          && chain.length > 0
          && WRITERS.contains(chain[0].getSubjectX500Principal().getName());
    }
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
