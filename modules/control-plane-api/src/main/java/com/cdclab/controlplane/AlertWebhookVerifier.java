package com.cdclab.controlplane;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
final class AlertWebhookVerifier {
  private final byte[] expected;

  AlertWebhookVerifier(@Value("${ALERTMANAGER_WEBHOOK_SECRET}") String secret) {
    if (secret.isBlank()) {
      throw new IllegalArgumentException("Missing webhook secret");
    }
    expected = digest("WebhookSecret " + secret);
  }

  boolean accepts(String header) {
    return header != null && MessageDigest.isEqual(expected, digest(header));
  }

  static String hash(String value) {
    return HexFormat.of().formatHex(digest(value));
  }

  private static byte[] digest(String text) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
