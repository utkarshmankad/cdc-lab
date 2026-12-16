package com.cdclab.traffic;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Schema Registry, token endpoint and compatibility check on one local port. */
final class StubServices implements AutoCloseable {
  static final String ENVELOPE =
      """
      {"type":"record","name":"Envelope","namespace":"cdc.public.products","fields":[
       {"name":"before","type":["null",{"type":"record","name":"Value","fields":[
         {"name":"product_id","type":{"type":"string","connect.name":"io.debezium.data.Uuid"}},
         {"name":"description","type":["null","string"],"default":null}],
         "connect.name":"cdc.public.products.Value"}],"default":null},
       {"name":"after","type":["null","Value"],"default":null},
       {"name":"op","type":"string"}]}
      """;

  /** Request body and headers last sent to each path. */
  final Map<String, String> bodies = new ConcurrentHashMap<>();

  final Map<String, String> authorization = new ConcurrentHashMap<>();
  final Map<String, String> idempotencyKeys = new ConcurrentHashMap<>();
  private final HttpServer server;

  StubServices() throws IOException {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.start();
  }

  /** A stub on which every service works and the candidate is compatible. */
  static StubServices accepting() throws IOException {
    var stub = new StubServices();
    stub.on("/subjects/cdc.public.products-value/versions/latest", 200, registered(ENVELOPE));
    stub.on("/default/token", 200, "{\"access_token\":\"synthetic\"}");
    stub.on(
        "/api/v1/schemas/cdc.public.products-value/compatibility-check",
        200,
        "{\"compatibilityLevel\":\"BACKWARD\",\"compatible\":true}");
    return stub;
  }

  static String registered(String schema) {
    return new com.fasterxml.jackson.databind.ObjectMapper()
        .createObjectNode()
        .put("schema", schema)
        .toString();
  }

  void on(String path, int status, String response) {
    try {
      server.removeContext(path);
    } catch (IllegalArgumentException first) {
      // Nothing to replace.
    }
    server.createContext(
        path,
        exchange -> {
          try (exchange) {
            var headers = exchange.getRequestHeaders();
            bodies.put(
                path, new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            authorization.put(path, String.valueOf(headers.getFirst("Authorization")));
            idempotencyKeys.put(path, String.valueOf(headers.getFirst("Idempotency-Key")));
            byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
            exchange.getResponseBody().write(bytes);
          }
        });
  }

  URI uri(String path) {
    return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + path);
  }

  CompatibilityGate gate() {
    return new CompatibilityGate(uri(""), uri(""), uri("/default/token"), "synthetic&value");
  }

  @Override
  public void close() {
    server.stop(0);
  }
}
