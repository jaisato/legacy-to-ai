package com.jasato.search;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

@Component
@Profile("!migrate")
public class VectorIndex {
  public static final String MODEL =
      "bge-m3:7907646426070047a77226ac3e684fbbe8410524f7b4a74d02837e43f2146bab";
  public static final String COLLECTION = "legacy_bge_m3_790764_v1";
  private final RestClient client;
  private volatile boolean initialized;

  public VectorIndex(
      @Value("${index.qdrant-url}") String url, @Value("${index.qdrant-key}") String key) {
    client = IndexConfig.http(5).baseUrl(url).defaultHeader("api-key", key).build();
  }

  public synchronized void initialize() {
    if (initialized) return;
    JsonNode response;
    try {
      response = client.get().uri("/collections/" + COLLECTION).retrieve().body(JsonNode.class);
    } catch (HttpClientErrorException.NotFound missing) {
      try {
        client
            .put()
            .uri("/collections/" + COLLECTION)
            .body(Map.of("vectors", Map.of("size", 1024, "distance", "Cosine")))
            .retrieve()
            .toBodilessEntity();
      } catch (HttpClientErrorException alreadyCreated) {
        if (alreadyCreated.getStatusCode().value() != 409) throw alreadyCreated;
      }
      response = client.get().uri("/collections/" + COLLECTION).retrieve().body(JsonNode.class);
    }
    JsonNode vectors = response.path("result").path("config").path("params").path("vectors");
    if (vectors.path("size").asInt() != 1024 || !vectors.path("distance").asText().equals("Cosine"))
      throw new IllegalStateException("Vector collection contract mismatch");
    initialized = true;
  }

  public void probe() {
    initialize();
    client.get().uri("/collections/" + COLLECTION).retrieve().toBodilessEntity();
  }

  public void upsert(Projection p, float[] vector) {
    initialize();
    validateVector(vector);
    Map<String, Object> payload =
        Map.of(
            "tenant_id",
            p.tenantId().toString(),
            "aggregate_type",
            p.type(),
            "aggregate_id",
            p.id().toString(),
            "aggregate_version",
            p.version(),
            "model_revision",
            MODEL,
            "owner_id",
            p.ownerId() == null ? "public" : p.ownerId().toString());
    client
        .put()
        .uri("/collections/" + COLLECTION + "/points?wait=true")
        .body(
            Map.of(
                "points",
                List.of(Map.of("id", pointId(p).toString(), "vector", vector, "payload", payload))))
        .retrieve()
        .toBodilessEntity();
  }

  public static UUID pointId(Projection p) {
    return UUID.nameUUIDFromBytes(
        (p.tenantId() + ":" + p.type() + ":" + p.id() + ":" + p.version() + ":" + MODEL)
            .getBytes(StandardCharsets.UTF_8));
  }

  public void deleteThrough(
      UUID tenant, String type, UUID id, long version, boolean includeVersion) {
    initialize();
    var must = new ArrayList<Map<String, Object>>();
    must.add(match("tenant_id", tenant.toString()));
    must.add(match("aggregate_type", type));
    must.add(match("aggregate_id", id.toString()));
    must.add(
        Map.of(
            "key", "aggregate_version", "range", Map.of(includeVersion ? "lte" : "lt", version)));
    client
        .post()
        .uri("/collections/" + COLLECTION + "/points/delete?wait=true")
        .body(Map.of("filter", Map.of("must", must)))
        .retrieve()
        .toBodilessEntity();
  }

  public List<Candidate> search(UUID tenant, float[] vector, int limit) {
    return search(tenant, vector, limit, null);
  }

  public List<Candidate> search(UUID tenant, float[] vector, int limit, UUID customerId) {
    initialize();
    validateVector(vector);
    var filter = new HashMap<String, Object>();
    filter.put(
        "must", List.of(match("tenant_id", tenant.toString()), match("model_revision", MODEL)));
    if (customerId != null)
      filter.put(
          "should",
          List.of(match("aggregate_type", "product"), match("owner_id", customerId.toString())));
    JsonNode response =
        client
            .post()
            .uri("/collections/" + COLLECTION + "/points/query")
            .body(Map.of("query", vector, "limit", limit, "with_payload", true, "filter", filter))
            .retrieve()
            .body(JsonNode.class);
    var results = new ArrayList<Candidate>();
    for (JsonNode point : response.path("result").path("points")) {
      var p = point.path("payload");
      results.add(
          new Candidate(
              p.path("aggregate_type").asText(),
              UUID.fromString(p.path("aggregate_id").asText()),
              p.path("aggregate_version").asLong(),
              point.path("score").asDouble()));
    }
    return results;
  }

  static Map<String, Object> match(String key, String value) {
    return Map.of("key", key, "match", Map.of("value", value));
  }

  static void validateVector(float[] vector) {
    if (vector.length != 1024) throw new PermanentIndexException("Embedding dimension mismatch");
    for (float v : vector)
      if (!Float.isFinite(v)) throw new PermanentIndexException("Invalid embedding");
  }

  public record Candidate(
      @com.fasterxml.jackson.annotation.JsonProperty("aggregate_type") String type,
      @com.fasterxml.jackson.annotation.JsonProperty("aggregate_id") UUID id,
      @com.fasterxml.jackson.annotation.JsonProperty("aggregate_version") long version,
      double score) {}
}
