package com.cdclab.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.UUID;
import org.junit.jupiter.api.Test;

class CorrelationIdTest {
  @Test
  void preservesCanonicalUuidAndGeneratesWhenMissingOrInvalid() {
    String input = "A12F0019-94BE-44CC-A822-5B618FE3E210";
    assertThat(CorrelationId.fromHeader(input).toString())
        .isEqualTo(input.toLowerCase(java.util.Locale.ROOT));
    assertThat(CorrelationId.fromHeader(null).value()).isInstanceOf(UUID.class);
    assertThat(CorrelationId.fromHeader("1-1-1-1-1").toString()).hasSize(36);
    assertThat(CorrelationId.fromHeader("bad\nheader").toString()).hasSize(36);
    assertThat(CorrelationId.create()).isNotEqualTo(CorrelationId.create());
    assertThatThrownBy(() -> new CorrelationId(null)).isInstanceOf(NullPointerException.class);
  }
}
