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
    try {
      var snapshot =
          jdbc.queryForMap(
              "SELECT aggregate_version,analytics::text FROM commerce.analytics_current WHERE tenant_id=? AND aggregate_type=? AND aggregate_id=?",
              tenant,
              type,
              id);
      if (((Number) snapshot.get("aggregate_version")).longValue() != version)
        throw new IllegalStateException("Event version differs from source transaction");
      body.put("analytics", json.readTree((String) snapshot.get("analytics")));
      jdbc.update(
          "INSERT INTO commerce.outbox(id,aggregatetype,aggregateid,type,payload) VALUES (?,?,?,?,?::jsonb)",
          event,
          type,
          tenant + ":" + type + ":" + id,
          operation,
          json.writeValueAsString(body));
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Cannot serialize domain event", e);
    }
  }
}
