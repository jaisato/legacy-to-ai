package com.jasato.legacy.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

final class BearerFilter extends OncePerRequestFilter {
  private final TokenService tokens;

  BearerFilter(TokenService tokens) {
    this.tokens = tokens;
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest request, HttpServletResponse response, FilterChain chain)
      throws ServletException, IOException {
    String authorization = request.getHeader("Authorization");
    if (authorization != null) {
      var actor =
          authorization.startsWith("Bearer ")
              ? tokens.authenticate(authorization.substring(7))
              : java.util.Optional.<Actor>empty();
      if (actor.isEmpty()) {
        response.setStatus(401);
        response.setHeader("WWW-Authenticate", "Bearer");
        return;
      }
      var authenticated =
          UsernamePasswordAuthenticationToken.authenticated(
              actor.get(), null, actor.get().getAuthorities());
      SecurityContextHolder.getContext().setAuthentication(authenticated);
    }
    chain.doFilter(request, response);
  }
}
