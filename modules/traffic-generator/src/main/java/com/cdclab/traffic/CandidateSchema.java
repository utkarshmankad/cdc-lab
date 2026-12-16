package com.cdclab.traffic;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * The Avro schema that Debezium will register once a nullable text column has been added to a
 * table. It is derived from the registered envelope, so everything else in it stays the same.
 */
final class CandidateSchema {
  private static final ObjectMapper JSON = new ObjectMapper();

  private CandidateSchema() {}

  /**
   * Adds an optional string at the end of the row image.
   *
   * @param envelope the registered Debezium envelope schema
   * @param column the new source column
   * @return the candidate; equal to the input if the column is already registered as such
   */
  static String withOptionalString(String envelope, String column) {
    try {
      JsonNode root = JSON.readTree(envelope);
      ArrayNode columns = rowColumns(root);
      ObjectNode field = JSON.createObjectNode().put("name", column);
      field.putArray("type").add("null").add("string");
      field.putNull("default");
      JsonNode registered = named(columns, column);
      if (registered == null) {
        columns.add(field);
      } else if (!registered.equals(field)) {
        throw new IllegalStateException(
            "column " + column + " is already registered with another type");
      }
      return JSON.writeValueAsString(root);
    } catch (JsonProcessingException malformed) {
      throw new IllegalStateException("the registered schema is not JSON", malformed);
    }
  }

  /** The envelope declares the row type in its field "before" and refers to it in "after". */
  private static ArrayNode rowColumns(JsonNode envelope) {
    JsonNode before = named(envelope.path("fields"), "before");
    if (before != null) {
      for (JsonNode branch : before.path("type")) {
        if (branch.path("fields") instanceof ArrayNode columns) {
          return columns;
        }
      }
    }
    throw new IllegalStateException("the registered schema is not a Debezium envelope");
  }

  private static JsonNode named(JsonNode fields, String name) {
    for (JsonNode field : fields) {
      if (name.equals(field.path("name").asText())) {
        return field;
      }
    }
    return null;
  }
}
