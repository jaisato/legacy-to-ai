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
@RequestMapping("/internal/v1/admin/recovery")
public class RecoveryController {
  private final RecoveryJobs jobs;
  private final String token;

  public RecoveryController(RecoveryJobs jobs, @Value("${index.admin-token:}") String token) {
    this.jobs = jobs;
    this.token = token;
  }

  private void authorize(String auth) {
    if (token.length() < 32
        || !MessageDigest.isEqual(
            auth.getBytes(StandardCharsets.UTF_8),
            ("Bearer " + token).getBytes(StandardCharsets.UTF_8)))
      throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
  }

  @PutMapping("/{id}")
  public Map<String, Object> submit(
      @RequestHeader(value = "Authorization", defaultValue = "") String auth,
      @PathVariable UUID id,
      @RequestBody RecoveryJobs.Request request) {
    authorize(auth);
    return jobs.submit(id, request);
  }

  @GetMapping("/{id}")
  public Map<String, Object> status(
      @RequestHeader(value = "Authorization", defaultValue = "") String auth,
      @PathVariable UUID id) {
    authorize(auth);
    return jobs.status(id);
  }
}
