package com.cdclab.controlplane;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

class ConnectorConfigBuilderTest {
  @Test
  void constrainedConfig() throws Exception {
    var config =
        new ConnectorConfigBuilder("")
            .build(
                SourceValidationTest.request(
                    "postgres-source",
                    5432,
                    "slot_2",
                    List.of("public.products", "public.debezium_signal", "public.cdc_heartbeat")))
            .config();
    assertThat(config)
        .containsEntry("slot.name", "slot_2")
        .containsEntry("database.password", "${env:CDC_SOURCE_DB_PASSWORD}")
        .containsEntry("topic.prefix", "cdc")
        .containsEntry(
            "table.include.list", "public.products,public.debezium_signal,public.cdc_heartbeat")
        .containsEntry("snapshot.include.collection.list", "public.products,public.debezium_signal")
        .containsEntry("signal.data.collection", "public.debezium_signal")
        .containsEntry("tombstones.on.delete", "false")
        .containsEntry("publication.autocreate.mode", "disabled")
        .doesNotContainKeys("database.sslmode", "value.converter", "key.converter");
  }

  @Test
  void aTlsStackVerifiesTheDatabase() throws Exception {
    var config =
        new ConnectorConfigBuilder("/pki/ca.pem")
            .build(
                SourceValidationTest.request(
                    "postgres-source",
                    5432,
                    "slot_2",
                    List.of("public.products", "public.debezium_signal", "public.cdc_heartbeat")))
            .config();
    assertThat(config)
        .containsEntry("database.sslmode", "verify-full")
        .containsEntry("database.sslrootcert", "/pki/ca.pem");
  }
}
