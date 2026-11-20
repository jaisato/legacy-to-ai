package com.jasato.legacy.security;

import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;
import org.springframework.security.web.context.SecurityContextHolderFilter;

@Configuration
public class SecurityConfiguration {
  @Bean
  PasswordEncoder passwordEncoder() {
    return new BCryptPasswordEncoder(12);
  }

  // Separate chains deliberately prevent browser sessions or Basic auth from authenticating API
  // calls.
  // https://docs.spring.io/spring-security/reference/6.5/servlet/configuration/java.html
  @Bean
  @Order(0)
  @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
  SecurityFilterChain metrics(
      HttpSecurity http,
      @org.springframework.beans.factory.annotation.Value("${telemetry.scrape-token:}")
          String token)
      throws Exception {
    return http.securityMatcher("/actuator/prometheus")
        .sessionManagement(
            session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
        .requestCache(cache -> cache.disable())
        .authorizeHttpRequests(
            auth ->
                auth.anyRequest()
                    .access(
                        (authentication, context) ->
                            new org.springframework.security.authorization.AuthorizationDecision(
                                token.length() >= 32
                                    && java.security.MessageDigest.isEqual(
                                        ("Bearer " + token)
                                            .getBytes(java.nio.charset.StandardCharsets.UTF_8),
                                        java.util.Objects.toString(
                                                context.getRequest().getHeader("Authorization"), "")
                                            .getBytes(java.nio.charset.StandardCharsets.UTF_8)))))
        .build();
  }

  @Bean
  @Order(1)
  @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
  SecurityFilterChain api(HttpSecurity http, TokenService tokens) throws Exception {
    return http.securityMatcher("/api/**")
        .csrf(csrf -> csrf.disable())
        .sessionManagement(
            session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
        .requestCache(cache -> cache.disable())
        .authorizeHttpRequests(auth -> auth.anyRequest().authenticated())
        .exceptionHandling(
            errors ->
                errors.authenticationEntryPoint(
                    (request, response, error) -> {
                      response.setStatus(401);
                      response.setHeader("WWW-Authenticate", "Bearer");
                    }))
        .addFilterBefore(new BearerFilter(tokens), UsernamePasswordAuthenticationFilter.class)
        .build();
  }

  @Bean
  @Order(2)
  @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
  SecurityFilterChain browser(HttpSecurity http, IdentityService identities) throws Exception {
    return http.authorizeHttpRequests(
            auth ->
                auth.requestMatchers("/", "/error", "/actuator/health", "/actuator/health/**")
                    .permitAll()
                    .anyRequest()
                    .authenticated())
        .formLogin(form -> form.defaultSuccessUrl("/shop", true))
        .logout(Customizer.withDefaults())
        .addFilterAfter(new SessionRefreshFilter(identities), SecurityContextHolderFilter.class)
        .build();
  }
}
