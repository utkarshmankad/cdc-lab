package com.cdclab.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class KafkaClientSecurityTest {

  @Test
  void withoutAnAccountTheClientKeepsItsDefaults() {
    assertThat(KafkaClientSecurity.clientProperties(null, null)).isEmpty();
    assertThat(KafkaClientSecurity.clientProperties(" ", "ignored")).isEmpty();
  }

  @Test
  void anAccountUsesScramOverTls() {
    assertThat(KafkaClientSecurity.clientProperties("cdc-sink", "local-only"))
        .hasSize(3)
        .containsEntry("security.protocol", "SASL_SSL")
        .containsEntry("sasl.mechanism", "SCRAM-SHA-512")
        .containsEntry(
            "sasl.jaas.config",
            "org.apache.kafka.common.security.scram.ScramLoginModule required"
                + " username=\"cdc-sink\" password=\"local-only\";");
  }

  @Test
  void aPasswordCannotAddLoginOptions() {
    assertThat(KafkaClientSecurity.clientProperties("a", "x\" y=\"\\").get("sasl.jaas.config"))
        .endsWith("password=\"x\\\" y=\\\"\\\\\";");
  }

  @Test
  void anAccountNeedsAPassword() {
    assertThatThrownBy(() -> KafkaClientSecurity.clientProperties("cdc-sink", ""))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("KAFKA_SASL_PASSWORD must be set");
  }
}
