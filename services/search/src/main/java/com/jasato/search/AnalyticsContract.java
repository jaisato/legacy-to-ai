package com.jasato.search;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

/** Strict v2 compatibility boundary. The search index never embeds analytical facts from Kafka. */
final class AnalyticsContract {
  static void validate(JsonNode event) {
    String type = event.path("aggregate_type").asText();
    String operation = event.path("event_type").asText();
    if (operation.endsWith(".snapshot")) {
      var baseline = event.path("baseline_id");
      require(
          baseline.isTextual()
              && UUID.fromString(baseline.textValue()).toString().equals(baseline.textValue()));
    } else require(!event.has("baseline_id"));
    var operations =
        new HashSet<>(Set.of(type + ".created", type + ".updated", type + ".snapshot"));
    if (!type.equals("order")) operations.add(type + ".deleted");
    require(operations.contains(operation));
    for (String field : Set.of("event_id", "tenant_id", "aggregate_id")) {
      var value = event.path(field);
      require(
          value.isTextual()
              && UUID.fromString(value.textValue()).toString().equals(value.textValue()));
    }
    if (event.has("traceparent"))
      require(
          event.path("traceparent").isTextual()
              && event
                  .path("traceparent")
                  .textValue()
                  .matches("[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}"));
    JsonNode facts = event.path("analytics");
    require(facts.isObject());
    Set<String> fields =
        switch (type) {
          case "customer" -> Set.of("deleted");
          case "product" -> Set.of("deleted", "currency", "price", "stock");
          case "order" ->
              Set.of("deleted", "currency", "total", "status", "line_count", "total_quantity");
          default -> throw new IllegalArgumentException("Invalid analytics aggregate");
        };
    var actual = new HashSet<String>();
    facts.fieldNames().forEachRemaining(actual::add);
    require(actual.equals(fields) && facts.path("deleted").isBoolean());
    if (!operation.endsWith(".snapshot"))
      require(facts.path("deleted").booleanValue() == operation.endsWith(".deleted"));
    if (type.equals("customer")) return;
    require(facts.path("currency").isTextual() && facts.path("currency").textValue().equals("EUR"));
    if (type.equals("product")) {
      money(facts.path("price"), 12);
      integer(facts.path("stock"), 0, 1000000);
    } else {
      require(!facts.path("deleted").booleanValue());
      money(facts.path("total"), 14);
      require(
          facts.path("status").isTextual()
              && Set.of("CREATED", "CONFIRMED", "SHIPPED", "DELIVERED", "CANCELLED")
                  .contains(facts.path("status").textValue()));
      integer(facts.path("line_count"), 1, 100);
      integer(facts.path("total_quantity"), 1, 1000000);
    }
  }

  private static void integer(JsonNode value, int minimum, int maximum) {
    require(
        value.isIntegralNumber()
            && value.canConvertToInt()
            && value.intValue() >= minimum
            && value.intValue() <= maximum);
  }

  private static void money(JsonNode value, int digits) {
    require(
        value.isTextual()
            && value.textValue().matches("(0|[1-9][0-9]{0," + (digits - 1) + "})\\.[0-9]{2}"));
  }

  private static void require(boolean valid) {
    if (!valid) throw new IllegalArgumentException("Invalid analytics contract");
  }
}
