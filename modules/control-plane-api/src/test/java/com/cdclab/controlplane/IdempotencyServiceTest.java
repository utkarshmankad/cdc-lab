package com.cdclab.controlplane;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class IdempotencyServiceTest {
  @Test
  void requestIdentityIncludesPathMethodAndCanonicalJson() {
    String h = IdempotencyService.hash("POST", "/a", "{\"b\":1,\"a\":2}");
    assertThat(h)
        .hasSize(64)
        .isEqualTo(IdempotencyService.hash("POST", "/a", "{ \"a\":2,\"b\":1}"))
        .isNotEqualTo(IdempotencyService.hash("POST", "/b", "{\"a\":2,\"b\":1}"))
        .isNotEqualTo(IdempotencyService.hash("PUT", "/a", "{\"a\":2,\"b\":1}"));
    assertThat(IdempotencyService.hash("DELETE", "/a", null))
        .isEqualTo(IdempotencyService.hash("DELETE", "/a", " "));
    assertThatThrownBy(() -> IdempotencyService.hash("POST", "/", "{"))
        .hasMessage("VALIDATION_ERROR");
  }
}
