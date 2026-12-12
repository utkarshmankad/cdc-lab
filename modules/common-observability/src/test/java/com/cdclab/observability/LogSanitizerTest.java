package com.cdclab.observability;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class LogSanitizerTest {
  static Stream<String> secrets() {
    return Stream.of(
        "Authorization: Bearer synthetic-credential",
        "authorization=Basic synthetic-credential",
        "Authorization: WebhookSecret synthetic-credential",
        "Bearer synthetic-credential",
        "password=synthetic-credential",
        "client_secret: synthetic-credential",
        "access_token=synthetic-credential",
        "api_key=synthetic-credential",
        "dbPass=synthetic-credential",
        "{\"password\":\"synthetic-credential with spaces\"}",
        "password='synthetic-credential with spaces'",
        "password=\"synthetic-credential",
        "password=\"synthetic-credential\\\"still-secret\"",
        "jdbc:postgresql://local:synthetic-credential@localhost/retail?password=synthetic-credential",
        "jdbc:postgresql://localhost/retail?user=synthetic&password=synthetic-credential");
  }

  @ParameterizedTest
  @MethodSource("secrets")
  void removesCredentialVariants(String input) {
    assertThat(LogSanitizer.sanitize(input))
        .contains("[REDACTED]")
        .doesNotContain("synthetic-credential", "with spaces", "still-secret");
  }

  @Test
  void removesJwtAndSyntheticPii() {
    String jwt = "eyJhbGciOiJub25lIn0" + ".eyJzdWIiOiJ0ZXN0In0.c3ludGhldGlj";
    assertThat(LogSanitizer.sanitize(jwt)).isEqualTo("[REDACTED]");
    assertThat(LogSanitizer.sanitize("synthetic@example.com")).isEqualTo("[REDACTED]");
    String phone = "+1 " + "202 " + "555 " + "0100";
    assertThat(LogSanitizer.sanitize(phone)).isEqualTo("[REDACTED]");
    String card = "4111".repeat(4);
    assertThat(LogSanitizer.sanitize(card)).isEqualTo("[REDACTED]");
  }

  @Test
  void preservesUsefulDiagnosticsAndHandlesNull() {
    assertThat(LogSanitizer.sanitize(null)).isEmpty();
    assertThat(LogSanitizer.sanitize("topic=cdc.public.products offset=42"))
        .isEqualTo("topic=cdc.public.products offset=42");
    assertThat(LogSanitizer.sanitize("a\nb\tc\u001b")).isEqualTo("a b c");
  }

  @Test
  void boundsOutputAndDoesNotLeakTruncatedCredentials() {
    assertThat(LogSanitizer.sanitize("x".repeat(20000)))
        .hasSize(LogSanitizer.MAX_TEXT_LENGTH)
        .endsWith("...[truncated]");
    assertThat(LogSanitizer.sanitize("password=\"" + "s".repeat(20000)))
        .isEqualTo("password=[REDACTED]");
  }

  @Test
  @Timeout(2)
  void adversarialInputDoesNotCauseUnboundedRegexWork() {
    assertThat(LogSanitizer.sanitize("a".repeat(1000000))).hasSize(LogSanitizer.MAX_TEXT_LENGTH);
    assertThat(LogSanitizer.sanitize("password=\"" + "\\\"".repeat(10000))).doesNotContain("\\\"");
  }
}
