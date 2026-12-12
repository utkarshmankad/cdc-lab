package com.cdclab.controlplane;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.security.oauth2.jwt.Jwt;

class ScopeAuthorizationTest {
  private static final Instant NOW = Instant.parse("2026-12-12T12:00:00Z");

  private static Jwt.Builder token() {
    return Jwt.withTokenValue("fixture")
        .header("alg", "RS256")
        .issuer(SecurityConfig.ISSUER)
        .issuedAt(NOW)
        .expiresAt(NOW.plusSeconds(900))
        .audience(List.of("cdc-lab-control-plane"))
        .claim("client_id", "cdc-reader")
        .claim("roles", List.of("ROLE_VIEWER"))
        .claim("scope", "cdc:read cdc:write cdc:admin");
  }

  @Test
  void rejectInvalidClaims() {
    assertThat(SecurityConfig.valid(token().build(), NOW)).isTrue();
    for (var jwt :
        List.of(
            token().issuer("https://example.org").build(),
            token().audience(List.of("other")).build(),
            token().expiresAt(NOW.plusSeconds(901)).build(),
            token().notBefore(NOW.plusSeconds(31)).build(),
            token().claim("client_id", "unknown").build(),
            token().claim("roles", List.of("ROLE_ADMIN")).build(),
            token().claims(c -> c.remove("scope")).build(),
            token().claims(c -> c.remove("iat")).build(),
            token().claims(c -> c.remove("exp")).build(),
            token().claims(c -> c.remove("client_id")).build())) {
      assertThat(SecurityConfig.valid(jwt, NOW)).isFalse();
    }
    assertThat(SecurityConfig.valid(token().build(), NOW.plusSeconds(931))).isFalse();
    assertThat(SecurityConfig.valid(token().build(), NOW.minusSeconds(31))).isFalse();
  }

  @Test
  void rolesCapGrantsEvenWithExtraScopes() {
    for (String client : List.of("cdc-reader", "cdc-operator", "cdc-admin")) {
      var jwt = token().claim("client_id", client).build();
      assertThat(SecurityConfig.allowed(jwt, "cdc:read")).isTrue();
      assertThat(SecurityConfig.allowed(jwt, "cdc:write")).isEqualTo(!client.equals("cdc-reader"));
      assertThat(SecurityConfig.allowed(jwt, "cdc:admin")).isEqualTo(client.equals("cdc-admin"));
      assertThat(SecurityConfig.allowed(jwt, "other")).isFalse();
    }
    assertThat(SecurityConfig.allowed(token().claim("scope", "other").build(), "cdc:read"))
        .isFalse();
  }
}
