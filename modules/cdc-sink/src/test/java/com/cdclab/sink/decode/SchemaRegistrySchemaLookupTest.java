package com.cdclab.sink.decode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.avro.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SchemaRegistrySchemaLookupTest {

  private static final String AVRO =
      "{\"type\":\"record\",\"name\":\"Key\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}";

  private static final Map<String, Response> RESPONSES =
      Map.of(
          "/schemas/ids/1",
              new Response(200, "{\"schema\":" + quote(AVRO) + ",\"extra\":{\"a\":[1]}}"),
          "/schemas/ids/2", new Response(404, "{\"error_code\":40403}"),
          "/schemas/ids/3", new Response(503, "busy"),
          "/schemas/ids/4", new Response(200, "{\"schemaType\":\"PROTOBUF\",\"schema\":\"x\"}"),
          "/schemas/ids/5", new Response(200, "[1,2]"),
          "/schemas/ids/6", new Response(200, "{\"subject\":\"s\"}"),
          "/schemas/ids/7", new Response(200, "{\"schema\":\"{not avro\"}"),
          "/schemas/ids/8", new Response(200, "{\"schema\": "));

  private HttpServer server;
  private final AtomicInteger requests = new AtomicInteger();
  private SchemaRegistrySchemaLookup lookup;

  @BeforeEach
  void start() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          requests.incrementAndGet();
          Response response = RESPONSES.get(exchange.getRequestURI().getPath());
          byte[] body = response.body().getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(response.status(), body.length);
          try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
          }
        });
    server.start();
    lookup =
        new SchemaRegistrySchemaLookup(
            URI.create("http://127.0.0.1:" + server.getAddress().getPort()),
            HttpClient.newHttpClient());
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  @Test
  void fetchesOnceAndCaches() throws PoisonPillException {
    Schema first = lookup.byId(1);
    Schema second = lookup.byId(1);
    assertThat(first.getName()).isEqualTo("Key");
    assertThat(second).isSameAs(first);
    assertThat(requests).hasValue(1);
  }

  @Test
  void anUnknownIdIsAPoisonPill() {
    assertThatThrownBy(() -> lookup.byId(2))
        .isInstanceOf(PoisonPillException.class)
        .hasMessage("unknown schema id 2");
  }

  @Test
  void aRegistryErrorIsTransient() {
    assertThatThrownBy(() -> lookup.byId(3))
        .isInstanceOf(TransientSinkException.class)
        .hasMessageContaining("HTTP 503");
  }

  @Test
  void nonAvroAndMalformedSchemasArePoisonPills() {
    assertThatThrownBy(() -> lookup.byId(4)).hasMessageContaining("PROTOBUF, not Avro");
    assertThatThrownBy(() -> lookup.byId(5)).hasMessageContaining("malformed registry response");
    assertThatThrownBy(() -> lookup.byId(6)).hasMessageContaining("has no schema");
    assertThatThrownBy(() -> lookup.byId(7)).hasMessageContaining("not a valid Avro schema");
    assertThatThrownBy(() -> lookup.byId(8)).hasMessageContaining("malformed registry response");
  }

  @Test
  void anUnreachableRegistryIsTransient() throws IOException {
    int port;
    try (ServerSocket socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    SchemaRegistrySchemaLookup unreachable =
        new SchemaRegistrySchemaLookup(
            URI.create("http://127.0.0.1:" + port), HttpClient.newHttpClient());
    assertThatThrownBy(() -> unreachable.byId(1))
        .isInstanceOf(TransientSinkException.class)
        .hasMessage("schema registry unreachable");
  }

  @Test
  void interruptionIsTransientAndKeepsTheFlag() {
    Thread.currentThread().interrupt();
    try {
      assertThatThrownBy(() -> lookup.byId(1)).isInstanceOf(TransientSinkException.class);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      Thread.interrupted();
    }
  }

  private static String quote(String text) {
    return "\"" + text.replace("\"", "\\\"") + "\"";
  }

  private record Response(int status, String body) {}
}
