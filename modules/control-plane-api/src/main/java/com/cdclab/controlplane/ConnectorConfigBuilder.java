package com.cdclab.controlplane;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Builds the connector configuration from the template. The Avro converters and their Schema
 * Registry settings are those of the Connect workers (docker-compose.yml).
 */
@Component
final class ConnectorConfigBuilder {
  record Connector(String name, Map<String, String> config) {
    Connector {
      config = Map.copyOf(config);
    }
  }

  private final Connector template;
  private final String sourceRootCert;

  /**
   * Creates the builder.
   *
   * @param sourceRootCert CA file on the workers that signed the source database's certificate;
   *     blank if the database has no TLS
   */
  ConnectorConfigBuilder(@Value("${cdc.connector.source-root-cert:}") String sourceRootCert)
      throws IOException {
    this.sourceRootCert = sourceRootCert;
    try (var in = new ClassPathResource("retail-pg-source.json").getInputStream()) {
      template = new JsonMapper().readValue(in, Connector.class);
    }
  }

  Connector build(SourceValidation.Registration r) {
    var config = new HashMap<>(template.config());
    config.put("slot.name", r.slotName());
    config.put("table.include.list", String.join(",", r.tableIncludeList()));
    config.put(
        "snapshot.include.collection.list",
        r.tableIncludeList().stream()
            .filter(t -> !t.equals("public.cdc_heartbeat"))
            .collect(Collectors.joining(",")));
    if (!sourceRootCert.isBlank()) {
      config.put("database.sslmode", "verify-full");
      config.put("database.sslrootcert", sourceRootCert);
    }
    return new Connector(r.connectorName(), config);
  }
}
