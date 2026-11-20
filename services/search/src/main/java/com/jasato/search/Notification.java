package com.jasato.search;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record Notification(
    UUID eventId,
    UUID tenantId,
    String type,
    UUID id,
    long version,
    Instant occurredAt,
    String traceparent) {
  public static Notification parse(ObjectMapper json, String body, String key, String topic)
      throws Exception {
    JsonNode node =
        json.reader()
            .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .readTree(body);
    if (node == null || !node.isObject()) throw new IllegalArgumentException("Invalid object");
    var allowed =
        new java.util.HashSet<>(
            Set.of(
                "event_id",
                "tenant_id",
                "aggregate_type",
                "aggregate_id",
                "aggregate_version",
                "event_type",
                "schema_version",
                "occurred_at",
                "traceparent"));
    boolean v2 =
        node.path("schema_version").isIntegralNumber()
            && node.path("schema_version").canConvertToInt()
            && node.path("schema_version").intValue() == 2;
    if (v2) {
      allowed.add("analytics");
      allowed.add("baseline_id");
      AnalyticsContract.validate(node);
    }
    var fields = node.fieldNames();
    while (fields.hasNext())
      if (!allowed.contains(fields.next())) throw new IllegalArgumentException("Unknown field");
    String type = node.path("aggregate_type").asText();
    if (!Set.of("product", "order", "customer").contains(type)
        || !node.path("schema_version").isIntegralNumber()
        || !node.path("schema_version").canConvertToInt()
        || (!v2 && node.path("schema_version").asInt() != 1)
        || !node.path("aggregate_version").isIntegralNumber()
        || !node.path("aggregate_version").canConvertToLong()
        || node.path("aggregate_version").asLong() < 1
        || !node.path("event_type").isTextual()
        || node.path("event_type").asText().isBlank())
      throw new IllegalArgumentException("Invalid schema");
    Notification event =
        new Notification(
            UUID.fromString(node.path("event_id").asText()),
            UUID.fromString(node.path("tenant_id").asText()),
            type,
            UUID.fromString(node.path("aggregate_id").asText()),
            node.path("aggregate_version").asLong(),
            Instant.parse(node.path("occurred_at").asText()),
            TraceContext.validated(node.path("traceparent").asText()));
    if (!topic.equals("legacy.events." + type) || !event.key().equals(key))
      throw new IllegalArgumentException("Routing mismatch");
    return event;
  }

  public String key() {
    return tenantId + ":" + type + ":" + id;
  }
}
