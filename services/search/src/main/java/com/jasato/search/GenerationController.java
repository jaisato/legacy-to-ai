package com.jasato.search;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@Profile("!migrate")
@RequestMapping("/internal/v1/admin/generations")
public class GenerationController {
  private final Generations service;
  private final String token;

  public GenerationController(Generations service, @Value("${index.admin-token:}") String token) {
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

  @PostMapping("/{id}")
  public Map<String, Object> submit(
      @RequestHeader(value = "Authorization", defaultValue = "") String auth,
      @PathVariable UUID id,
      @RequestBody Map<String, Object> body) {
    authorize(auth);
    if (!Set.of("kind", "target", "template").containsAll(body.keySet()))
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    return service.submit(
        id,
        new Generations.Request(
            (String) body.get("kind"),
            body.get("target") == null ? null : UUID.fromString((String) body.get("target")),
            (String) body.get("template")));
  }

  @GetMapping
  public Map<String, Object> status(
      @RequestHeader(value = "Authorization", defaultValue = "") String auth) {
    authorize(auth);
    return service.status();
  }

  @GetMapping("/{id}")
  public Map<String, Object> operation(
      @RequestHeader(value = "Authorization", defaultValue = "") String auth,
      @PathVariable UUID id) {
    authorize(auth);
    return service.operation(id);
  }

  @ExceptionHandler({
    IllegalArgumentException.class,
    ClassCastException.class,
    org.springframework.http.converter.HttpMessageNotReadableException.class
  })
  ResponseEntity<?> invalid() {
    return ResponseEntity.badRequest().body(Map.of("error", "Invalid generation request"));
  }

  @ExceptionHandler(RuntimeException.class)
  ResponseEntity<?> unavailable(RuntimeException error) {
    if (error instanceof ResponseStatusException status)
      return ResponseEntity.status(status.getStatusCode()).build();
    return ResponseEntity.status(503).body(Map.of("error", "Generation operation unavailable"));
  }
}
