package com.cdclab.controlplane;

import io.swagger.v3.oas.annotations.enums.SecuritySchemeType;
import io.swagger.v3.oas.annotations.security.SecurityScheme;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.web.AuthenticationEntryPoint;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.access.AccessDeniedHandler;

@Configuration
@org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity
@SecurityScheme(
    name = "bearerAuth",
    type = SecuritySchemeType.HTTP,
    scheme = "bearer",
    bearerFormat = "JWT")
public class SecurityConfig {
  static final String ISSUER = "http://oauth2-server:8085/default";
  private static final Map<String, String> ROLES =
      Map.of(
          "cdc-reader", "ROLE_VIEWER", "cdc-operator", "ROLE_OPERATOR", "cdc-admin", "ROLE_ADMIN");

  static boolean valid(Jwt jwt, Instant now) {
    Instant issued = jwt.getIssuedAt(), expires = jwt.getExpiresAt(), start = jwt.getNotBefore();
    String role =
        ROLES.getOrDefault(
            jwt.getClaimAsString("client_id") == null ? "" : jwt.getClaimAsString("client_id"), "");
    return ISSUER.equals(jwt.getClaimAsString("iss"))
        && List.of("cdc-lab-control-plane").equals(jwt.getAudience())
        && issued != null
        && expires != null
        && expires.isAfter(issued)
        && !expires.isAfter(issued.plusSeconds(900))
        && !issued.isAfter(now.plusSeconds(30))
        && expires.isAfter(now.minusSeconds(30))
        && (start == null || !start.isAfter(now.plusSeconds(30)))
        && !role.isEmpty()
        && List.of(role).equals(jwt.getClaimAsStringList("roles"))
        && jwt.getClaims().get("scope") instanceof String;
  }

  @Bean
  JwtDecoder jwtDecoder(@Value("${cdc.jwks:http://oauth2-server:8085/default/jwks}") String uri) {
    var decoder =
        NimbusJwtDecoder.withJwkSetUri(uri).jwsAlgorithm(SignatureAlgorithm.RS256).build();
    decoder.setJwtValidator(jwt ->
        valid(jwt, Instant.now())
            ? OAuth2TokenValidatorResult.success()
            : OAuth2TokenValidatorResult.failure(new OAuth2Error("invalid_token")));
    return decoder;
  }

  static boolean allowed(Jwt jwt, String scope) {
    String client = jwt.getClaimAsString("client_id");
    String grants = jwt.getClaimAsString("scope");
    return grants != null
        && List.of(grants.split(" ")).contains(scope)
        && switch (scope) {
          case "cdc:read" -> ROLES.containsKey(client);
          case "cdc:write" -> "cdc-operator".equals(client) || "cdc-admin".equals(client);
          case "cdc:admin" -> "cdc-admin".equals(client);
          default -> false;
        };
  }

  @Bean
  SecurityFilterChain security(HttpSecurity http, ApiErrors errors) {
    try {
      AuthenticationEntryPoint unauthorized =
          (req, res, e) -> {
            res.setHeader("WWW-Authenticate", "Bearer");
            errors.write(req, res, 401, "UNAUTHORIZED");
          };
      AccessDeniedHandler forbidden = (req, res, e) -> errors.write(req, res, 403, "FORBIDDEN");
      // Stateless bearer headers only. No cookie or session can authenticate a request.
      return http.sessionManagement(c -> c.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
          .authorizeHttpRequests(c ->
              c.requestMatchers(
                      HttpMethod.GET,
                      "/actuator/health",
                      "/actuator/prometheus",
                      "/v3/api-docs/**",
                      "/swagger-ui/**",
                      "/swagger-ui.html")
                  .permitAll()
                  .anyRequest()
                  .access((auth, ctx) -> {
                    String scope =
                        switch (ctx.getRequest().getMethod()) {
                          case "GET", "HEAD" -> "cdc:read";
                          case "DELETE" -> "cdc:admin";
                          default -> "cdc:write";
                        };
                    return new org.springframework.security.authorization.AuthorizationDecision(
                        auth.get().getPrincipal() instanceof Jwt j && allowed(j, scope));
                  }))
          .oauth2ResourceServer(c ->
              c.jwt(org.springframework.security.config.Customizer.withDefaults())
                  .authenticationEntryPoint(unauthorized)
                  .accessDeniedHandler(forbidden))
          .exceptionHandling(
              c -> c.authenticationEntryPoint(unauthorized).accessDeniedHandler(forbidden))
          .build();
    } catch (Exception ex) {
      throw new IllegalStateException("Security initialization failed", ex);
    }
  }
}
