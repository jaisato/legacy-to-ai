package com.jasato.search;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@Profile("!migrate")
public class SearchController {
  private final VectorIndex vectors;
  private final EmbeddingModel embeddings;
  private final String expected;
  private final Generations generations;

  public SearchController(
      Generations generations,
      VectorIndex vectors,
      EmbeddingModel embeddings,
      @Value("${index.service-token}") String token) {
    this.generations = generations;
    this.vectors = vectors;
    this.embeddings = embeddings;
    this.expected = "Bearer " + token;
  }

  @PostMapping("/internal/v1/search")
  public List<VectorIndex.Candidate> search(
      @RequestHeader(value = "Authorization", defaultValue = "") String auth,
      @RequestBody Query query) {
    if (!MessageDigest.isEqual(
        auth.getBytes(StandardCharsets.UTF_8), expected.getBytes(StandardCharsets.UTF_8)))
      throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
    if (query.tenantId() == null
        || query.query() == null
        || query.query().isBlank()
        || query.query().length() > 200
        || query.limit() < 1
        || query.limit() > 20
        || !Set.of("ADMIN", "OPERATOR", "CUSTOMER").contains(String.valueOf(query.role()))
        || ("CUSTOMER".equals(query.role()) && query.customerId() == null))
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    return generations.read(
        g ->
            vectors.search(
                g,
                query.tenantId(),
                embeddings.embed(query.query()),
                query.limit(),
                "CUSTOMER".equals(query.role()) ? query.customerId() : null));
  }

  public record Query(
      @com.fasterxml.jackson.annotation.JsonProperty("tenant_id") UUID tenantId,
      String query,
      int limit,
      String role,
      @com.fasterxml.jackson.annotation.JsonProperty("customer_id") UUID customerId) {}

  @ExceptionHandler({
    IllegalArgumentException.class,
    org.springframework.http.converter.HttpMessageNotReadableException.class
  })
  ResponseEntity<?> invalid(Exception ignored) {
    return ResponseEntity.badRequest().body(Map.of("error", "Invalid request"));
  }

  @ExceptionHandler(RuntimeException.class)
  ResponseEntity<?> unavailable(RuntimeException error) {
    if (error instanceof ResponseStatusException status)
      return ResponseEntity.status(status.getStatusCode()).build();
    return ResponseEntity.status(503).body(Map.of("error", "Search temporarily unavailable"));
  }
}
