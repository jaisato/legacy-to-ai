package com.jasato.legacy.analytics;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jasato.legacy.domain.DomainException;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class AnalyticsBaselines {
  private final JdbcTemplate db;
  private final ObjectMapper json;

  public AnalyticsBaselines(JdbcTemplate db, ObjectMapper json) {
    this.db = db;
    this.json = json;
  }

  @Transactional(timeout = 45)
  public JsonNode create(UUID id) {
    db.execute("SET LOCAL statement_timeout='30s'");
    db.execute("SET LOCAL lock_timeout='3s'");
    if (!Boolean.TRUE.equals(
        db.queryForObject("SELECT pg_try_advisory_xact_lock(7410293)", Boolean.class)))
      throw new DomainException(503, "Another baseline is running; retry the same UUID");
    var existing =
        db.queryForList(
            "SELECT summary::text FROM commerce.analytics_baselines WHERE id=?", String.class, id);
    if (!existing.isEmpty()) return parse(existing.getFirst());
    if (db.queryForObject("SELECT count(*) FROM commerce.analytics_baselines", Long.class) >= 10000)
      throw new DomainException(429, "Baseline audit capacity reached");
    // The INSERT SELECT and returned aggregates share ONE MVCC statement snapshot.
    // No source reread, version bump or independently fetched historical state.
    String summary =
        db.queryForObject(
            """
      WITH inserted AS (
        INSERT INTO commerce.outbox(id,aggregatetype,aggregateid,type,payload)
        SELECT md5(?::text || ':' || tenant_id::text || ':' || aggregate_type || ':' || aggregate_id::text)::uuid,
          aggregate_type,tenant_id::text || ':' || aggregate_type || ':' || aggregate_id::text,
          aggregate_type || '.snapshot',
          jsonb_build_object('event_id',md5(?::text || ':' || tenant_id::text || ':' || aggregate_type || ':' || aggregate_id::text)::uuid,
            'tenant_id',tenant_id,'aggregate_type',aggregate_type,'aggregate_id',aggregate_id,
            'aggregate_version',aggregate_version,'event_type',aggregate_type || '.snapshot',
            'schema_version',2,'occurred_at',to_char(statement_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
            'baseline_id',?::text,'analytics',analytics)
        FROM commerce.analytics_current ORDER BY tenant_id,aggregate_type,aggregate_id LIMIT 100001
        RETURNING payload
      ), grouped AS (
        SELECT payload->>'tenant_id' AS tenant_id,payload->>'aggregate_type' AS aggregate_type,
          (payload->'analytics'->>'deleted')::boolean AS deleted,
          COALESCE(payload->'analytics'->>'status','') AS status,count(*) AS entities,
          sum(COALESCE(payload->'analytics'->>'price',payload->'analytics'->>'total')::numeric)::text AS amount,
          sum((payload->'analytics'->>'stock')::bigint) AS stock,
          sum((payload->'analytics'->>'total_quantity')::bigint) AS quantity
        FROM inserted GROUP BY 1,2,3,4
      )
      SELECT jsonb_build_object('baseline_id',?::text,'item_count',(SELECT count(*) FROM inserted),
        'groups',COALESCE((SELECT jsonb_agg(to_jsonb(g) ORDER BY tenant_id,aggregate_type,deleted,status) FROM grouped g),'[]'::jsonb))::text
      """,
            String.class,
            id,
            id,
            id,
            id);
    JsonNode result = parse(summary);
    if (result.path("item_count").asInt() > 100000)
      throw new DomainException(413, "Baseline exceeds 100000 aggregate bound");
    db.update(
        "INSERT INTO commerce.analytics_baselines(id,summary) VALUES(?,?::jsonb)", id, summary);
    return result;
  }

  public JsonNode get(UUID id) {
    var rows =
        db.queryForList(
            "SELECT summary::text FROM commerce.analytics_baselines WHERE id=?", String.class, id);
    if (rows.isEmpty()) throw new DomainException(404, "Baseline not found");
    return parse(rows.getFirst());
  }

  private JsonNode parse(String value) {
    try {
      return json.readTree(value);
    } catch (com.fasterxml.jackson.core.JsonProcessingException error) {
      throw new IllegalStateException("Invalid stored baseline summary", error);
    }
  }
}
