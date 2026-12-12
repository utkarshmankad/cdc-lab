package com.cdclab.sink.decode;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.avro.Schema;
import org.apache.avro.SchemaParseException;

/**
 * Looks schemas up with {@code GET /schemas/ids/{id}} and caches them for the life of the process
 * (Schema Registry IDs are immutable).
 */
public final class SchemaRegistrySchemaLookup implements SchemaLookup {

  private static final JsonFactory JSON = new JsonFactory();
  private static final Duration TIMEOUT = Duration.ofSeconds(10);

  private final URI baseUri;
  private final HttpClient http;
  private final Map<Integer, Schema> cache = new ConcurrentHashMap<>();

  /**
   * Creates a lookup.
   *
   * @param baseUri Schema Registry base URI, for example {@code http://schema-registry:8081}
   * @param http the HTTP client to use
   */
  public SchemaRegistrySchemaLookup(URI baseUri, HttpClient http) {
    this.baseUri = Objects.requireNonNull(baseUri, "baseUri");
    this.http = Objects.requireNonNull(http, "http");
  }

  @Override
  public Schema byId(int schemaId) throws PoisonPillException {
    Schema cached = cache.get(schemaId);
    if (cached != null) {
      return cached;
    }
    Schema schema = fetch(schemaId);
    cache.put(schemaId, schema);
    return schema;
  }

  private Schema fetch(int schemaId) throws PoisonPillException {
    HttpRequest request =
        HttpRequest.newBuilder(baseUri.resolve("/schemas/ids/" + schemaId))
            .timeout(TIMEOUT)
            .header("Accept", "application/vnd.schemaregistry.v1+json")
            .GET()
            .build();
    HttpResponse<String> response;
    try {
      response = http.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    } catch (IOException unreachable) {
      throw new TransientSinkException("schema registry unreachable", unreachable);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new TransientSinkException(
          "interrupted while reading the schema registry", interrupted);
    }
    int status = response.statusCode();
    if (status == 404) {
      throw new PoisonPillException("unknown schema id " + schemaId);
    }
    if (status != 200) {
      throw new TransientSinkException("schema registry returned HTTP " + status, null);
    }
    return parse(schemaId, response.body());
  }

  private static Schema parse(int schemaId, String body) throws PoisonPillException {
    String schemaText = null;
    String schemaType = "AVRO";
    try (JsonParser parser = JSON.createParser(body)) {
      if (parser.nextToken() != JsonToken.START_OBJECT) {
        throw new PoisonPillException("schema id " + schemaId + ": malformed registry response");
      }
      while (parser.nextToken() == JsonToken.FIELD_NAME) {
        String field = parser.currentName();
        JsonToken value = parser.nextToken();
        if ("schema".equals(field) && value == JsonToken.VALUE_STRING) {
          schemaText = parser.getText();
        } else if ("schemaType".equals(field) && value == JsonToken.VALUE_STRING) {
          schemaType = parser.getText();
        } else {
          parser.skipChildren();
        }
      }
    } catch (IOException malformed) {
      throw new PoisonPillException(
          "schema id " + schemaId + ": malformed registry response", malformed);
    }
    if (!"AVRO".equals(schemaType)) {
      throw new PoisonPillException("schema id " + schemaId + " is " + schemaType + ", not Avro");
    }
    if (schemaText == null) {
      throw new PoisonPillException("schema id " + schemaId + ": registry response has no schema");
    }
    try {
      return new Schema.Parser().parse(schemaText);
    } catch (SchemaParseException invalid) {
      throw new PoisonPillException(
          "schema id " + schemaId + " is not a valid Avro schema", invalid);
    }
  }
}
