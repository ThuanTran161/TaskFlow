package io.github.thuantran161.taskflow.server;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.interfaces.RSAPublicKey;
import java.time.Duration;
import java.util.List;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.converter.RsaKeyConverters;
import org.springframework.security.oauth2.core.*;
import org.springframework.security.oauth2.jwt.*;
import org.springframework.security.web.SecurityFilterChain;

@Configuration(proxyBeanMethods = false)
class AccessPolicy {
  @Bean
  SecurityFilterChain security(HttpSecurity http) throws Exception {
    http.csrf(csrf -> csrf.disable())
        .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
        .requestCache(c -> c.disable());
    String mode = System.getenv().getOrDefault("TASKFLOW_AUTH_MODE", "jwt");
    if (mode.equals("demo")) {
      http.authorizeHttpRequests(auth -> auth.anyRequest().permitAll());
    } else {
      if (!mode.equals("jwt")) throw new IllegalArgumentException("Unknown authentication mode");
      var decoder = decoder();
      http.oauth2ResourceServer(server -> server.jwt(jwt -> jwt.decoder(decoder)));
      http.authorizeHttpRequests(
          auth ->
              auth.requestMatchers(
                      HttpMethod.GET,
                      "/actuator/health",
                      "/actuator/health/liveness",
                      "/actuator/health/readiness",
                      "/ops/index.html",
                      "/ops/console.css",
                      "/ops/console.js")
                  .permitAll()
                  .requestMatchers(HttpMethod.POST, "/api/v1/jobs", "/api/v1/jobs/scheduled")
                  .hasAuthority("SCOPE_jobs.write")
                  .requestMatchers(HttpMethod.GET, "/api/v1/jobs/*", "/api/v1/jobs/*/events")
                  .hasAuthority("SCOPE_jobs.read")
                  .requestMatchers(
                      HttpMethod.GET,
                      "/actuator/prometheus",
                      "/ws/ops",
                      "/api/v1/ops/events",
                      "/api/v1/queues/*/stats",
                      "/api/v1/workers")
                  .hasAuthority("SCOPE_ops.read")
                  .anyRequest()
                  .denyAll());
    }
    return http.build();
  }

  private static String required(String name) {
    String value = System.getenv(name);
    if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + name);
    return value;
  }

  private static JwtDecoder decoder() throws Exception {
    String issuer = required("TASKFLOW_JWT_ISSUER");
    String audience = required("TASKFLOW_JWT_AUDIENCE");
    RSAPublicKey key;
    try (var input = Files.newInputStream(Path.of(required("TASKFLOW_JWT_PUBLIC_KEY")))) {
      key = RsaKeyConverters.x509().convert(input);
    }
    if (key == null || key.getModulus().bitLength() < 2048)
      throw new IllegalArgumentException("Require RSA public key of at least 2048 bits");
    var decoder = NimbusJwtDecoder.withPublicKey(key).build();
    OAuth2TokenValidator<Jwt> claims =
        token ->
            token.getExpiresAt() != null
                    && token.getAudience() != null
                    && token.getAudience().contains(audience)
                ? OAuth2TokenValidatorResult.success()
                : OAuth2TokenValidatorResult.failure(new OAuth2Error("invalid_token"));
    decoder.setJwtValidator(
        new DelegatingOAuth2TokenValidator<>(
            List.of(
                new JwtIssuerValidator(issuer), new JwtTimestampValidator(Duration.ZERO), claims)));
    return decoder;
  }
}
