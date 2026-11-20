package com.jasato.legacy.projection;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;
import org.springframework.web.filter.OncePerRequestFilter;

@Configuration
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
public class InternalProjectionSecurity {
  // A dedicated credential: the index-service token must never open support tickets.
  @Bean
  @Order(-3)
  SecurityFilterChain supportTicketsChain(
      HttpSecurity http, @Value("${support-tickets.service-token:}") String token)
      throws Exception {
    return authenticated(
        http.securityMatcher("/internal/v1/support-tickets/**"), token, "support-tickets-service");
  }

  @Bean
  @Order(-2)
  SecurityFilterChain analytics(HttpSecurity http, @Value("${analytics.admin-token:}") String token)
      throws Exception {
    return authenticated(http.securityMatcher("/internal/v1/analytics/**"), token, "index-service");
  }

  @Bean
  @Order(-1)
  SecurityFilterChain inventory(HttpSecurity http, @Value("${index.admin-token:}") String token)
      throws Exception {
    return authenticated(http.securityMatcher("/internal/v1/inventory/**"), token, "index-service");
  }

  @Bean
  @Order(0)
  SecurityFilterChain internal(HttpSecurity http, @Value("${index.service-token:}") String token)
      throws Exception {
    return authenticated(http.securityMatcher("/internal/**"), token, "index-service");
  }

  private SecurityFilterChain authenticated(HttpSecurity http, String token, String principal)
      throws Exception {
    return http.csrf(c -> c.disable())
        .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
        .requestCache(c -> c.disable())
        .authorizeHttpRequests(a -> a.anyRequest().authenticated())
        .exceptionHandling(e -> e.authenticationEntryPoint((req, res, ex) -> res.setStatus(401)))
        .addFilterBefore(
            new OncePerRequestFilter() {
              @Override
              protected void doFilterInternal(
                  HttpServletRequest request, HttpServletResponse response, FilterChain chain)
                  throws ServletException, IOException {
                SecurityContextHolder.clearContext();
                String header = request.getHeader("Authorization");
                if (token.length() >= 32
                    && header != null
                    && header.startsWith("Bearer ")
                    && MessageDigest.isEqual(
                        token.getBytes(StandardCharsets.UTF_8),
                        header.substring(7).getBytes(StandardCharsets.UTF_8))) {
                  SecurityContextHolder.getContext()
                      .setAuthentication(
                          new UsernamePasswordAuthenticationToken(principal, null, List.of()));
                }
                chain.doFilter(request, response);
              }
            },
            UsernamePasswordAuthenticationFilter.class)
        .build();
  }
}
