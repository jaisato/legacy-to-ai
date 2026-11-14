package com.jasato.search;

import java.nio.charset.StandardCharsets;
import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;

/** Closed descriptor registry: a template rebuild, never arbitrary model selection. */
public record Generation(
    UUID id,
    String collection,
    String model,
    int dimensions,
    String distance,
    String template,
    String query,
    boolean legacyIds) {
  static final UUID LEGACY_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
  static final String DIGEST = "7907646426070047a77226ac3e684fbbe8410524f7b4a74d02837e43f2146bab";
  static final Generation LEGACY =
      new Generation(
          LEGACY_ID,
          VectorIndex.COLLECTION,
          VectorIndex.MODEL,
          1024,
          "Cosine",
          "v1",
          "raw-v1",
          true);

  public Generation {
    if (id == null
        || collection == null
        || !collection.matches("legacy_[a-z0-9_]{1,90}")
        || !VectorIndex.MODEL.equals(model)
        || dimensions != 1024
        || !"Cosine".equals(distance)
        || !Set.of("v1", "v2", "v3").contains(String.valueOf(template))
        || !"raw-v1".equals(query)
        || (legacyIds
            && (!LEGACY_ID.equals(id)
                || !VectorIndex.COLLECTION.equals(collection)
                || !"v1".equals(template))))
      throw new PermanentIndexException("Unsupported generation contract");
  }

  static Generation get(JdbcTemplate db, UUID id) {
    var row = db.queryForMap("SELECT * FROM indexing.generations WHERE id=?", id);
    return new Generation(
        id,
        (String) row.get("collection"),
        (String) row.get("model_revision"),
        ((Number) row.get("dimensions")).intValue(),
        (String) row.get("distance"),
        (String) row.get("template_revision"),
        (String) row.get("query_revision"),
        (Boolean) row.get("legacy_ids"));
  }

  static Generation active(JdbcTemplate db) {
    return get(
        db, db.queryForObject("SELECT active_id FROM indexing.generation_control", UUID.class));
  }

  String document(Projection p) {
    if (template.equals("v3")) return BoundedDocument.render(p, 0).content();
    String content =
        (template.equals("v2") ? "Entity: " + p.type() + "\n" : "") + p.title() + "\n" + p.text();
    if (content.length() > 16000)
      throw new PermanentIndexException("Projection exceeds embedding bound");
    return content;
  }

  UUID pointId(Projection p) {
    if (legacyIds) return VectorIndex.pointId(p);
    return UUID.nameUUIDFromBytes(
        (id
                + ":"
                + template
                + ":"
                + model
                + ":"
                + p.tenantId()
                + ":"
                + p.type()
                + ":"
                + p.id()
                + ":"
                + p.version())
            .getBytes(StandardCharsets.UTF_8));
  }

  static void desire(JdbcTemplate db, UUID tenant, String type, UUID id, long version) {
    db.update(
        "INSERT INTO indexing.generation_state(generation_id,tenant_id,aggregate_type,aggregate_id,desired_version) SELECT id,?,?,?,? FROM indexing.generations WHERE lifecycle IN ('active','building','validating','retired') ON CONFLICT(generation_id,tenant_id,aggregate_type,aggregate_id) DO UPDATE SET desired_version=greatest(indexing.generation_state.desired_version,excluded.desired_version),status=CASE WHEN excluded.desired_version>indexing.generation_state.desired_version THEN 'pending' ELSE indexing.generation_state.status END,attempts=CASE WHEN excluded.desired_version>indexing.generation_state.desired_version THEN 0 ELSE indexing.generation_state.attempts END,retry_at=CASE WHEN excluded.desired_version>indexing.generation_state.desired_version THEN now() ELSE indexing.generation_state.retry_at END",
        tenant,
        type,
        id,
        version);
  }
}
