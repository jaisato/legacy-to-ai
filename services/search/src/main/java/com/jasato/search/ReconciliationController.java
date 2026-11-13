package com.jasato.search;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@Profile("!migrate")
@RequestMapping("/internal/v1/admin/reconcile")
public class ReconciliationController {
  private final Reconciliation service;
  private final String token;

  public ReconciliationController(
      Reconciliation service, @Value("${index.admin-token:}") String token) {
    this.service = service;
    this.token = token;
  }

  private void authorize(String auth) {
    if (token.length() < 32
        || !MessageDigest.isEqual(
            auth.getBytes(StandardCharsets.UTF_8),
            ("Bearer " + token).getBytes(StandardCharsets.UTF_8)))
      throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
  }

  @PostMapping
  public Map<String, Object> start(
      @RequestHeader(value = "Authorization", defaultValue = "") String auth) {
    authorize(auth);
    return Map.of("run_id", service.start());
  }

  @GetMapping("/{id}")
  public Map<String, Object> status(
      @RequestHeader(value = "Authorization", defaultValue = "") String auth,
      @PathVariable UUID id) {
    authorize(auth);
    return service.status(id);
  }
}
