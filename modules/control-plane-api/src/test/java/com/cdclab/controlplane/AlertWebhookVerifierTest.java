package com.cdclab.controlplane;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class AlertWebhookVerifierTest {
  @Test
  void requiresExactSchemeAndCredential() {
    var verifier = new AlertWebhookVerifier("fixture");
    assertThat(verifier.accepts("WebhookSecret fixture")).isTrue();
    for (String bad :
        new String[] {
          null, "", "Bearer fixture", "WebhookSecret wrong", "WebhookSecret fixture "
        }) {
      assertThat(verifier.accepts(bad)).isFalse();
    }
    assertThatThrownBy(() -> new AlertWebhookVerifier(" "))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
