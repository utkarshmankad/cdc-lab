package com.cdclab.controlplane;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
final class ConnectorConfigBuilder {
  record Connector(String name, Map<String, String> config) {
    Connector {
      config = Map.copyOf(config);
    }
  }

  private final Connector template;

  ConnectorConfigBuilder() throws IOException {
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
    for (String side : java.util.List.of("key", "value")) {
      config.put(side + ".converter", "io.confluent.connect.avro.AvroConverter");
      config.put(side + ".converter.schema.registry.url", "http://schema-registry:8081");
    }
    return new Connector(r.connectorName(), config);
  }
}
