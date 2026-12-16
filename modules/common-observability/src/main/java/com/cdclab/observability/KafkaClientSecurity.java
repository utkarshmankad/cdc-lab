package com.cdclab.observability;

import java.util.Map;

/**
 * Security settings of the Kafka clients. The default stack uses an open listener inside its
 * network; the TLS stack gives every service a SCRAM account.
 */
public final class KafkaClientSecurity {

  private KafkaClientSecurity() {}

  /**
   * The client properties for an account. The brokers' certificates are checked against the trust
   * store of the JVM ({@code javax.net.ssl.trustStore}).
   *
   * @param username SCRAM account ({@code KAFKA_SASL_USERNAME}); blank for the open listener
   * @param password its password ({@code KAFKA_SASL_PASSWORD})
   * @return properties for a consumer, producer or admin client; empty without an account
   * @throws IllegalArgumentException if an account has no password
   */
  public static Map<String, String> clientProperties(String username, String password) {
    if (username == null || username.isBlank()) {
      return Map.of();
    }
    if (password == null || password.isBlank()) {
      throw new IllegalArgumentException("KAFKA_SASL_PASSWORD must be set");
    }
    return Map.of(
        "security.protocol",
        "SASL_SSL",
        "sasl.mechanism",
        "SCRAM-SHA-512",
        "sasl.jaas.config",
        "org.apache.kafka.common.security.scram.ScramLoginModule required username="
            + quoted(username)
            + " password="
            + quoted(password)
            + ";");
  }

  private static String quoted(String value) {
    return '"' + value.replace("\\", "\\\\").replace("\"", "\\\"") + '"';
  }
}
