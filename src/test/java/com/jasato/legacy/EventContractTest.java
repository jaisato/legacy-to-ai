package com.jasato.legacy;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import org.junit.jupiter.api.Test;

class EventContractTest {
  final ObjectMapper json = new ObjectMapper();
  final Path contract = Path.of("contracts/event-v1.schema.json");
  static final String GOLDEN =
      """
      {"event_id":"00000000-0000-0000-0000-000000000001",
       "tenant_id":"00000000-0000-0000-0000-000000000002",
       "aggregate_type":"product","aggregate_id":"00000000-0000-0000-0000-000000000003",
       "aggregate_version":1,"event_type":"product.created","schema_version":1,
       "occurred_at":"2026-11-13T00:00:00Z"}
      """;

  @Test
  void v1GoldenRecordAndEveryAggregateRemainReadable() throws Exception {
    var schema =
        JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
            .getSchema(
                Files.readString(contract),
                com.networknt.schema.SchemaValidatorsConfig.builder()
                    .formatAssertionsEnabled(true)
                    .build());
    var golden = (ObjectNode) json.readTree(GOLDEN);
    for (String type : Set.of("customer", "product", "order")) {
      golden.put("aggregate_type", type);
      golden.put("event_type", type + ".created");
      assertThat(schema.validate(golden)).isEmpty();
    }
  }

  @Test
  void contractRejectsMissingFieldsInvalidVersionsAndPersonalPayloads() throws Exception {
    var schema =
        JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
            .getSchema(
                Files.readString(contract),
                com.networknt.schema.SchemaValidatorsConfig.builder()
                    .formatAssertionsEnabled(true)
                    .build());
    for (String field :
        Set.of(
            "event_id",
            "tenant_id",
            "aggregate_type",
            "aggregate_id",
            "aggregate_version",
            "event_type",
            "schema_version",
            "occurred_at")) {
      var event = (ObjectNode) json.readTree(GOLDEN);
      event.remove(field);
      assertThat(schema.validate(event)).as("Missing %s", field).isNotEmpty();
    }
    for (String field : Set.of("email", "name", "address", "payload")) {
      var event = (ObjectNode) json.readTree(GOLDEN);
      event.put(field, "Forbidden personal data");
      assertThat(schema.validate(event)).isNotEmpty();
    }
    for (String field : Set.of("event_id", "tenant_id", "aggregate_id", "occurred_at")) {
      var malformed = (ObjectNode) json.readTree(GOLDEN);
      malformed.put(field, "not-a-valid-format");
      assertThat(schema.validate(malformed)).as("Malformed %s", field).isNotEmpty();
    }
    var event = (ObjectNode) json.readTree(GOLDEN);
    event.put("aggregate_version", 0);
    assertThat(schema.validate(event)).isNotEmpty();
    event.put("aggregate_version", 1);
    event.put("schema_version", 2);
    assertThat(schema.validate(event)).isNotEmpty();
  }

  @Test
  void publishedV1RequiredFieldsAndPropertySemanticsCannotChangeSilently() throws Exception {
    var schema = json.readTree(Files.readString(contract));
    var required = new java.util.HashSet<String>();
    schema.get("required").forEach(node -> required.add(node.asText()));
    assertThat(required)
        .containsExactlyInAnyOrder(
            "event_id",
            "tenant_id",
            "aggregate_type",
            "aggregate_id",
            "aggregate_version",
            "event_type",
            "schema_version",
            "occurred_at");
    var properties =
        json.readTree(
            """
        {"event_id":{"type":"string","format":"uuid"},
         "tenant_id":{"type":"string","format":"uuid"},
         "aggregate_type":{"enum":["customer","product","order"]},
         "aggregate_id":{"type":"string","format":"uuid"},
         "aggregate_version":{"type":"integer","minimum":1},
         "event_type":{"type":"string","minLength":1},"schema_version":{"const":1},
         "occurred_at":{"type":"string","format":"date-time"},"traceparent":{"type":"string"}}
        """);
    assertThat(schema.get("properties")).isEqualTo(properties);
    assertThat(schema.get("additionalProperties").asBoolean()).isFalse();
    assertThat(schema.get("type").asText()).isEqualTo("object");
  }
}
