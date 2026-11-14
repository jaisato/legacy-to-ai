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
    if (!initialized) {
      setup(Generation.LEGACY);
      initialized = true;
    }
  }

  public void setup(Generation g) {
    try {
      verify(g);
    } catch (HttpClientErrorException.NotFound absent) {
      try {
        ok(
            client
                .put()
                .uri("/collections/" + g.collection() + "?timeout=3")
                .body(Map.of("vectors", Map.of("size", g.dimensions(), "distance", g.distance())))
                .retrieve()
                .body(JsonNode.class));
      } catch (HttpClientErrorException concurrent) {
        if (concurrent.getStatusCode().value() != 409) throw concurrent;
      }
      verify(g);
    }
  }

  public void verify(Generation g) {
    var response =
        client.get().uri("/collections/" + g.collection()).retrieve().body(JsonNode.class);
    if (response == null) throw new IllegalStateException("Missing collection contract");
    var shape = response.path("result").path("config").path("params").path("vectors");
    if (shape.path("size").asInt() != g.dimensions()
        || !shape.path("distance").asText().equals(g.distance()))
      throw new IllegalStateException("Vector collection contract mismatch");
  }

  public void probe() {
    verify(Generation.LEGACY);
  }

  // Pinned 1.20.0 OpenAPI: GET /aliases, POST /collections/aliases?timeout=3.
  // https://github.com/qdrant/qdrant/blob/v1.20.0/docs/redoc/master/openapi.json
  public String alias() {
    var response = client.get().uri("/aliases").retrieve().body(JsonNode.class);
    if (response == null
        || !response.path("status").asText().equals("ok")
        || !response.path("result").path("aliases").isArray())
      throw new IllegalStateException("Invalid alias response");
    String result = null;
    for (var entry : response.path("result").path("aliases")) {
      if (!entry.path("alias_name").isTextual() || !entry.path("collection_name").isTextual())
        throw new IllegalStateException("Invalid alias entry");
      if (entry.path("alias_name").asText().equals("legacy_search")) {
        if (result != null) throw new IllegalStateException("Duplicate alias");
        result = entry.path("collection_name").asText();
      }
    }
    return result;
  }

  public void switchAlias(String previous, Generation target) {
    var actions = new ArrayList<Map<String, Object>>();
    if (previous != null)
      actions.add(Map.of("delete_alias", Map.of("alias_name", "legacy_search")));
    actions.add(
        Map.of(
            "create_alias",
            Map.of("alias_name", "legacy_search", "collection_name", target.collection())));
    ok(
        client
            .post()
            .uri("/collections/aliases?timeout=3")
            .body(Map.of("actions", actions))
            .retrieve()
            .body(JsonNode.class));
  }

  public Set<String> collections() {
    var response = client.get().uri("/collections").retrieve().body(JsonNode.class);
    if (response == null
        || !response.path("status").asText().equals("ok")
        || !response.path("result").path("collections").isArray())
      throw new IllegalStateException("Invalid collection inventory");
    var result = new HashSet<String>();
    for (var collection : response.path("result").path("collections")) {
      if (!collection.path("name").isTextual())
        throw new IllegalStateException("Invalid collection name");
      result.add(collection.path("name").asText());
    }
    return result;
  }

  public boolean exists(Generation g) {
    try {
      var response =
          client.get().uri("/collections/" + g.collection()).retrieve().body(JsonNode.class);
      if (response == null
          || !response.path("status").asText().equals("ok")
          || !response.path("result").isObject())
        throw new IllegalStateException("Invalid collection existence response");
      return true;
    } catch (HttpClientErrorException.NotFound absent) {
      return false;
    }
  }

  public void drop(Generation g) {
    if (!exists(g)) return;
    try {
      ok(
          client
              .delete()
              .uri("/collections/" + g.collection() + "?timeout=3")
              .retrieve()
              .body(JsonNode.class));
    } catch (HttpClientErrorException.NotFound absent) {
      /* Already removed by another acknowledged attempt. */
    }
  }

  private static void ok(JsonNode response) {
    if (response == null
        || !response.path("status").asText().equals("ok")
        || !response.path("result").isBoolean()
        || !response.path("result").booleanValue())
      throw new IllegalStateException("Qdrant control acknowledgement missing");
  }

  public void upsert(Projection p, float[] vector) {
    initialize();
    upsert(Generation.LEGACY, p, vector);
  }

  public void upsert(Generation g, Projection p, float[] vector) {
    if (g.template().equals("v3"))
      throw new IllegalArgumentException("Explicit selected v3 document required");
    upsert(g, p, vector, new BoundedDocument(-1, g.document(p)));
  }

  public void upsert(Generation g, Projection p, float[] vector, BoundedDocument document) {
    BoundedDocument expected =
        g.template().equals("v3")
            ? BoundedDocument.render(p, document.variant())
            : new BoundedDocument(-1, g.document(p));
    if (!expected.equals(document))
      throw new PermanentIndexException("Selected document identity mismatch");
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
            g.model(),
            "content_hash",
            document.hash(),
            "template_revision",
            g.template(),
            "owner_id",
            p.ownerId() == null ? "public" : p.ownerId().toString());
    if (g.template().equals("v3")) {
      payload = new HashMap<>(payload);
      payload.put("document_variant", document.variant());
    }
    completed(
        client
            .put()
            .uri("/collections/" + g.collection() + "/points?wait=true")
            .body(
                Map.of(
                    "points",
                    List.of(
                        Map.of(
                            "id", g.pointId(p).toString(), "vector", vector, "payload", payload))))
            .retrieve()
            .body(JsonNode.class));
  }

  // Qdrant 1.20 API: https://api.qdrant.tech/api-reference/points/get-points
  public JsonNode point(JsonNode id) {
    initialize();
    return point(Generation.LEGACY, id);
  }

  public JsonNode point(Generation g, JsonNode id) {
    var response =
        client
            .post()
            .uri("/collections/" + g.collection() + "/points")
            .body(Map.of("ids", List.of(id), "with_payload", true, "with_vector", true))
            .retrieve()
            .body(JsonNode.class);
    if (response == null
        || !response.path("result").isArray()
        || response.path("result").size() > 1)
      throw new IllegalStateException("Invalid point response");
    var rows = response.path("result");
    if (rows.isEmpty()) return null;
    if (!rows.get(0).path("id").equals(id))
      throw new IllegalStateException("Unexpected point identity");
    return rows.get(0);
  }

  public boolean matches(Projection p, String hash) {
    initialize();
    return matches(Generation.LEGACY, p, hash);
  }

  public boolean matches(Generation g, Projection p, String hash) {
    return matches(g, p, hash, null);
  }

  public boolean matches(Generation g, Projection p, String hash, Integer variant) {
    var point = point(g, new com.fasterxml.jackson.databind.node.TextNode(g.pointId(p).toString()));
    if (point == null) return false;
    var payload = point.path("payload");
    var vector = point.path("vector");
    return payload.path("tenant_id").asText().equals(p.tenantId().toString())
        && payload.path("aggregate_type").asText().equals(p.type())
        && payload.path("aggregate_id").asText().equals(p.id().toString())
        && payload.path("aggregate_version").asLong() == p.version()
        && payload.path("model_revision").asText().equals(g.model())
        && payload.path("template_revision").asText().equals(g.template())
        && payload.path("content_hash").asText().equals(hash)
        && (!g.template().equals("v3")
            || (variant != null
                && payload.path("document_variant").isIntegralNumber()
                && payload.path("document_variant").intValue() == variant))
        && payload
            .path("owner_id")
            .asText()
            .equals(p.ownerId() == null ? "public" : p.ownerId().toString())
        && vector.isArray()
        && vector.size() == 1024;
  }

  // Opaque next_page_offset, not arithmetic: UUID and unsigned integer point IDs are supported.
  // https://api.qdrant.tech/api-reference/points/scroll-points
  public JsonNode scroll(JsonNode offset) {
    initialize();
    return scroll(Generation.LEGACY, offset);
  }

  public JsonNode scroll(Generation g, JsonNode offset) {
    Map<String, Object> request = new HashMap<>();
    request.put("limit", 100);
    request.put("with_payload", false);
    request.put("with_vector", false);
    if (offset != null) request.put("offset", offset);
    var response =
        client
            .post()
            .uri("/collections/" + g.collection() + "/points/scroll")
            .body(request)
            .retrieve()
            .body(JsonNode.class);
    if (response == null || !response.path("result").isObject())
      throw new IllegalStateException("Invalid scroll response");
    var result = response.path("result");
    if (!result.path("points").isArray()
        || result.path("points").size() > 100
        || !result.has("next_page_offset")) throw new IllegalStateException("Invalid scroll page");
    for (var point : result.path("points"))
      if (!validPointId(point.path("id"))) throw new IllegalStateException("Invalid point ID");
    var next = result.path("next_page_offset");
    if (!next.isNull() && (!validPointId(next) || next.equals(offset)))
      throw new IllegalStateException("Invalid next offset");
    return result;
  }

  private static boolean validPointId(JsonNode id) {
    return id.isTextual() || id.isIntegralNumber();
  }

  public void deletePoint(JsonNode id) {
    initialize();
    deletePoint(Generation.LEGACY, id);
  }

  public void deletePoint(Generation g, JsonNode id) {
    completed(
        client
            .post()
            .uri("/collections/" + g.collection() + "/points/delete?wait=true")
            .body(Map.of("points", List.of(id)))
            .retrieve()
            .body(JsonNode.class));
  }

  // Pinned v1.20.0 OpenAPI UpdateResult: status required; operation_id optional/nullable uint64.
  // https://github.com/qdrant/qdrant/blob/v1.20.0/docs/redoc/master/openapi.json
  private static void completed(JsonNode response) {
    if (response == null
        || !response.path("status").asText().equals("ok")
        || !response.path("result").path("status").asText().equals("completed"))
      throw new IllegalStateException("Qdrant mutation completion not confirmed");
    var operation = response.path("result").path("operation_id");
    if (!operation.isMissingNode()
        && !operation.isNull()
        && (!operation.isIntegralNumber()
            || operation.bigIntegerValue().signum() < 0
            || operation.bigIntegerValue().bitLength() > 64))
      throw new IllegalStateException("Invalid Qdrant operation identifier");
  }

  public static UUID pointId(Projection p) {
    return UUID.nameUUIDFromBytes(
        (p.tenantId() + ":" + p.type() + ":" + p.id() + ":" + p.version() + ":" + MODEL)
            .getBytes(StandardCharsets.UTF_8));
  }

  public void deleteThrough(
      UUID tenant, String type, UUID id, long version, boolean includeVersion) {
    initialize();
    deleteThrough(Generation.LEGACY, tenant, type, id, version, includeVersion);
  }

  public void deleteThrough(
      Generation g, UUID tenant, String type, UUID id, long version, boolean includeVersion) {
    var must = new ArrayList<Map<String, Object>>();
    must.add(match("tenant_id", tenant.toString()));
    must.add(match("aggregate_type", type));
    must.add(match("aggregate_id", id.toString()));
    must.add(
        Map.of(
            "key", "aggregate_version", "range", Map.of(includeVersion ? "lte" : "lt", version)));
    completed(
        client
            .post()
            .uri("/collections/" + g.collection() + "/points/delete?wait=true")
            .body(Map.of("filter", Map.of("must", must)))
            .retrieve()
            .body(JsonNode.class));
  }

  public List<Candidate> search(UUID tenant, float[] vector, int limit) {
    return search(tenant, vector, limit, null);
  }

  public List<Candidate> search(UUID tenant, float[] vector, int limit, UUID customerId) {
    initialize();
    return search(Generation.LEGACY, tenant, vector, limit, customerId);
  }

  public List<Candidate> search(
      Generation g, UUID tenant, float[] vector, int limit, UUID customerId) {
    validateVector(vector);
    var filter = new HashMap<String, Object>();
    filter.put(
        "must",
        List.of(
            match("tenant_id", tenant.toString()),
            match("model_revision", g.model()),
            match("template_revision", g.template())));
    if (customerId != null)
      filter.put(
          "should",
          List.of(match("aggregate_type", "product"), match("owner_id", customerId.toString())));
    JsonNode response =
        client
            .post()
            .uri("/collections/" + g.collection() + "/points/query")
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
