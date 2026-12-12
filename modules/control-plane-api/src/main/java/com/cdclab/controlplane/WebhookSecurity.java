package com.cdclab.controlplane;

import org.apache.catalina.connector.Connector;
import org.springframework.boot.tomcat.servlet.TomcatServletWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.web.SecurityFilterChain;

@Configuration
class WebhookSecurity {
  static final String PATH = "/api/v1/alerts/webhook";

  @Bean
  Connector alertPort(
      @org.springframework.beans.factory.annotation.Value("${cdc.alert-port:8086}") int port) {
    Connector c = new Connector();
    c.setPort(port);
    return c;
  }

  @Bean
  WebServerFactoryCustomizer<TomcatServletWebServerFactory> alertListener(Connector port) {
    return factory -> factory.addAdditionalConnectors(port);
  }

  @Bean
  @Order(1)
  SecurityFilterChain alerts(
      HttpSecurity http, Connector port, AlertWebhookVerifier verifier, ApiErrors errors) {
    try {
      return http.securityMatcher(request ->
              request.getLocalPort() == port.getLocalPort() || PATH.equals(request.getRequestURI()))
          .sessionManagement(c ->
              c.sessionCreationPolicy(
                  org.springframework.security.config.http.SessionCreationPolicy.STATELESS))
          .csrf(c -> c.ignoringRequestMatchers(PATH))
          .authorizeHttpRequests(c ->
              c.requestMatchers(org.springframework.http.HttpMethod.POST, PATH)
                  .access((auth, ctx) -> {
                    var req = ctx.getRequest();
                    return new org.springframework.security.authorization.AuthorizationDecision(
                        req.getLocalPort() == port.getLocalPort()
                            && verifier.accepts(req.getHeader("Authorization")));
                  })
                  .anyRequest()
                  .denyAll())
          .exceptionHandling(c ->
              c.authenticationEntryPoint(
                      (req, res, e) -> errors.write(req, res, 401, "UNAUTHORIZED"))
                  .accessDeniedHandler(
                      (req, res, e) -> errors.write(req, res, 401, "UNAUTHORIZED")))
          .build();
    } catch (Exception e) {
      throw new IllegalStateException("Webhook initialization failed", e);
    }
  }
}
