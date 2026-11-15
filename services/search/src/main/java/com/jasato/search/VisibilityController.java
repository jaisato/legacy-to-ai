package com.jasato.search;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** Internal metadata only; public callers must first authorize the source entity. */
@RestController
@Profile("!migrate")
public class VisibilityController {
  private final Generations generations;
  private final JdbcTemplate db;
  private final String expected;

  public VisibilityController(
      Generations generations, JdbcTemplate db, @Value("${index.service-token}") String token) {
    this.generations = generations;
    this.db = db;
    this.expected = "Bearer " + token;
  }

  @GetMapping("/internal/v1/visibility/{tenant}/{type}/{id}")
  public Map<String, Object> status(
      @RequestHeader(value = "Authorization", defaultValue = "") String auth,
      @PathVariable UUID tenant,
      @PathVariable String type,
      @PathVariable UUID id) {
    if (!MessageDigest.isEqual(
        auth.getBytes(StandardCharsets.UTF_8), expected.getBytes(StandardCharsets.UTF_8)))
      throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
    if (!Set.of("product", "order").contains(type))
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    return generations.read(
        g -> {
          var rows =
              db.queryForList(
                  "SELECT desired_version,applied_version,status FROM indexing.generation_state WHERE generation_id=? AND tenant_id=? AND aggregate_type=? AND aggregate_id=?",
                  g.id(),
                  tenant,
                  type,
                  id);
          return rows.isEmpty()
              ? Map.of("status", "not_observed", "desired_version", 0L, "applied_version", 0L)
              : rows.getFirst();
        });
  }

  @ExceptionHandler(RuntimeException.class)
  ResponseEntity<?> unavailable(RuntimeException error) {
    return ResponseEntity.status(
            error instanceof ResponseStatusException status ? status.getStatusCode().value() : 503)
        .build();
  }
}
