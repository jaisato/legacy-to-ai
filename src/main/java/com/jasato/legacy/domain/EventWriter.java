package com.jasato.legacy.domain;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class EventWriter {
  private final JdbcTemplate jdbc;
  private final ObjectMapper json;

  public EventWriter(JdbcTemplate jdbc, ObjectMapper json) {
    this.jdbc = jdbc;
    this.json = json;
  }

  @org.springframework.transaction.annotation.Transactional(
      propagation = org.springframework.transaction.annotation.Propagation.MANDATORY)
  public void changed(UUID tenant, String type, UUID id, long version, String operation) {
    try {
      var snapshot =
          jdbc.queryForMap(
              "SELECT aggregate_version,analytics::text FROM commerce.analytics_current WHERE tenant_id=? AND aggregate_type=? AND aggregate_id=?",
              tenant,
              type,
              id);
      if (((Number) snapshot.get("aggregate_version")).longValue() != version)
        throw new IllegalStateException("Event version differs from source transaction");
      write(
          tenant, type, id, version, operation, json.readTree((String) snapshot.get("analytics")));
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Cannot serialize domain event", e);
    }
  }

  // Aggregates outside analytics_current (and its baselines) supply their typed facts directly.
  @org.springframework.transaction.annotation.Transactional(
      propagation = org.springframework.transaction.annotation.Propagation.MANDATORY)
  public void recorded(
      UUID tenant, String type, UUID id, long version, String operation, Object facts) {
    try {
      write(tenant, type, id, version, operation, facts);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Cannot serialize domain event", e);
    }
  }

  private void write(
      UUID tenant, String type, UUID id, long version, String operation, Object analytics)
      throws JsonProcessingException {
    UUID event = UUID.randomUUID();
    var body = new LinkedHashMap<String, Object>();
    body.put("event_id", event.toString());
    body.put("tenant_id", tenant.toString());
    body.put("aggregate_type", type);
    body.put("aggregate_id", id.toString());
    body.put("aggregate_version", version);
    body.put("event_type", operation);
    body.put("schema_version", 2);
    body.put("occurred_at", Instant.now().toString());
    String trace = com.jasato.legacy.TraceContext.current();
    if (trace != null) body.put("traceparent", trace);
    body.put("analytics", analytics);
    jdbc.update(
        "INSERT INTO commerce.outbox(id,aggregatetype,aggregateid,type,payload) VALUES (?,?,?,?,?::jsonb)",
        event,
        type,
        tenant + ":" + type + ":" + id,
        operation,
        json.writeValueAsString(body));
  }
}
