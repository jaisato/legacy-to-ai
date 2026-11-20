package com.jasato.legacy;

import static org.assertj.core.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SchemaValidatorsConfig;
import com.networknt.schema.SpecVersion;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

class SupportTicketTest extends CommerceTestSupport {
  static final String TOKEN = UUID.randomUUID().toString() + UUID.randomUUID();
  static final String INDEX_TOKEN = UUID.randomUUID().toString() + UUID.randomUUID();
  static final String PATH = "/internal/v1/support-tickets";
  static final String APPROVAL = hex();
  static final String INVALID = "{\"error\":\"Invalid request\"}";

  @DynamicPropertySource
  static void tokens(DynamicPropertyRegistry properties) {
    properties.add("support-tickets.service-token", () -> TOKEN);
    properties.add("index.service-token", () -> INDEX_TOKEN);
  }

  static String hex() {
    return (UUID.randomUUID().toString() + UUID.randomUUID()).replace("-", "");
  }

  Map<String, Object> body(UUID tenantId, String ref) {
    var body = new HashMap<String, Object>();
    body.put("tenant_id", tenantId);
    body.put("external_ref", ref);
    body.put("category", "infrastructure");
    body.put("priority", "P2");
    body.put("title", "Signal failure near the airport");
    body.put("description", "Synthetic description written by a person");
    body.put("affected_lines", List.of("R1", "R2N"));
    body.put("approved_by", "synthetic-approver");
    body.put("approval_ref", APPROVAL);
    return body;
  }

  Map<String, Object> with(Map<String, Object> body, String field, Object value) {
    var changed = new HashMap<>(body);
    changed.put(field, value);
    return changed;
  }

  int count(String sql, Object... args) {
    return jdbc.queryForObject(sql, Integer.class, args);
  }

  @Test
  void opensOnceAndReplaysTheSameTicketForAnIdenticalBody() throws Exception {
    String ref = hex();
    var body = body(tenant, ref);
    var opened = call(post(PATH), TOKEN, body, "open-1", 201);
    assertThat(opened.size()).isEqualTo(4);
    assertThat(opened.path("external_ref").asText()).isEqualTo(ref);
    assertThat(opened.path("status").asText()).isEqualTo("OPEN");
    assertThat(opened.path("opened_at").asText())
        .matches("^20[0-9]{2}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]{1,9})?Z$");
    // Same Idempotency-Key, then a crash re-delivery under a new key: both return the ticket.
    assertThat(call(post(PATH), TOKEN, body, "open-1", 200)).isEqualTo(opened);
    assertThat(call(post(PATH), TOKEN, body, "open-2", 200)).isEqualTo(opened);
    // A re-approval of the same content reuses the ticket under a new or the original key.
    var reapproved = with(with(body, "approved_by", "second-approver"), "approval_ref", hex());
    assertThat(call(post(PATH), TOKEN, reapproved, "open-4", 200)).isEqualTo(opened);
    assertThat(call(post(PATH), TOKEN, reapproved, "open-1", 200)).isEqualTo(opened);
    // A different body for the same external_ref, under a new key or the original key.
    var changed = with(body, "priority", "P1");
    assertThat(call(post(PATH), TOKEN, changed, "open-3", 409).toString()).doesNotContain(ref);
    call(post(PATH), TOKEN, changed, "open-1", 409);
    assertThat(
            count(
                "SELECT count(*) FROM commerce.idempotency WHERE tenant_id=? AND key='open-3'",
                tenant))
        .isZero();

    var ticket = call(get(PATH + "/" + opened.path("ticket_id").asText()), TOKEN, null, null, 200);
    assertThat(ticket.path("ticket_id")).isEqualTo(opened.path("ticket_id"));
    assertThat(ticket.path("tenant_id").asText()).isEqualTo(tenant.toString());
    assertThat(ticket.path("priority").asText()).isEqualTo("P2");
    assertThat(ticket.path("affected_lines").toString()).isEqualTo("[\"R1\",\"R2N\"]");
    assertThat(ticket.path("opened_by").asText()).isEqualTo("support-tickets-service");
    assertThat(ticket.path("approved_by").asText()).isEqualTo("synthetic-approver");
    assertThat(ticket.path("approval_ref").asText()).isEqualTo(APPROVAL);
    assertThat(ticket.path("opened_at")).isEqualTo(opened.path("opened_at"));
    assertThat(ticket.path("updated_at").asText()).isNotBlank();
    assertThat(ticket.path("version").asLong()).isEqualTo(1);
    call(get(PATH + "/" + UUID.randomUUID()), TOKEN, null, null, 404);
    var lookup = get(PATH).param("tenant_id", tenant.toString()).param("external_ref", ref);
    assertThat(call(lookup, TOKEN, null, null, 200)).isEqualTo(ticket);
    call(
        get(PATH).param("tenant_id", tenant.toString()).param("external_ref", hex()),
        TOKEN,
        null,
        null,
        404);
    call(
        get(PATH).param("tenant_id", UUID.randomUUID().toString()).param("external_ref", ref),
        TOKEN,
        null,
        null,
        404);

    // external_ref is unique per tenant, not globally.
    UUID other = UUID.randomUUID();
    jdbc.update("INSERT INTO commerce.tenants(id,name) VALUES (?,?)", other, "Other operator");
    assertThat(call(post(PATH), TOKEN, body(other, ref), "open-1", 201).path("ticket_id"))
        .isNotEqualTo(opened.path("ticket_id"));
    assertThat(count("SELECT count(*) FROM commerce.support_tickets WHERE external_ref=?", ref))
        .isEqualTo(2);
  }

  @Test
  void writesOneContractEventWithoutFreeTextOrApprover() throws Exception {
    var opened = call(post(PATH), TOKEN, body(tenant, hex()), "event", 201);
    call(post(PATH), TOKEN, body(tenant, opened.path("external_ref").asText()), "again", 200);
    var rows =
        jdbc.queryForList(
            "SELECT aggregatetype,aggregateid,type,payload::text FROM commerce.outbox WHERE payload->>'tenant_id'=?",
            tenant.toString());
    assertThat(rows).hasSize(1);
    String id = opened.path("ticket_id").asText();
    assertThat(rows.getFirst())
        .containsEntry("aggregatetype", "support_ticket")
        .containsEntry("aggregateid", tenant + ":support_ticket:" + id)
        .containsEntry("type", "support_ticket.opened");
    String payload = (String) rows.getFirst().get("payload");
    assertThat(payload)
        .doesNotContain("Signal failure", "Synthetic description", "synthetic-approver", APPROVAL);
    var event = (ObjectNode) mapper.readTree(payload);
    assertThat(event.path("aggregate_id").asText()).isEqualTo(id);
    assertThat(event.path("aggregate_version").asLong()).isEqualTo(1);
    assertThat(event.path("analytics").path("affected_lines").toString())
        .isEqualTo("[\"R1\",\"R2N\"]");
    var schema =
        JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
            .getSchema(
                Files.readString(Path.of("contracts/event-v2.schema.json")),
                SchemaValidatorsConfig.builder().formatAssertionsEnabled(true).build());
    assertThat(schema.validate(event)).isEmpty();
    ((ObjectNode) event.get("analytics")).put("title", "free text");
    assertThat(schema.validate(event)).isNotEmpty();
    // The per-aggregate version index rejects a second event for the same ticket version.
    assertThatThrownBy(
            () ->
                jdbc.update(
                    "INSERT INTO commerce.outbox(id,aggregatetype,aggregateid,type,payload) VALUES (?,?,?,?,?::jsonb)",
                    UUID.randomUUID(),
                    "support_ticket",
                    tenant + ":support_ticket:" + id,
                    "support_ticket.opened",
                    payload))
        .isInstanceOf(org.springframework.dao.DuplicateKeyException.class);
  }

  @Test
  void requiresTheDedicatedServiceToken() throws Exception {
    var body = body(tenant, hex());
    for (String token : new String[] {null, TOKEN + "x", INDEX_TOKEN, admin})
      call(post(PATH), token, body, "auth", 401);
    call(get(PATH + "/" + UUID.randomUUID()), INDEX_TOKEN, null, null, 401);
    call(get(PATH + "/" + UUID.randomUUID()), null, null, null, 401);
    call(
        get(PATH).param("tenant_id", tenant.toString()).param("external_ref", hex()),
        INDEX_TOKEN,
        null,
        null,
        401);
    assertThat(count("SELECT count(*) FROM commerce.support_tickets WHERE tenant_id=?", tenant))
        .isZero();
  }

  @Test
  void rejectsInvalidRequestsWithoutEchoingThem() throws Exception {
    var body = body(tenant, hex());
    String marker = "<marker-7f3a>";
    var invalid =
        List.of(
            with(body, "external_ref", hex().toUpperCase()),
            with(body, "external_ref", marker),
            with(body, "category", marker),
            with(body, "priority", "P5"),
            with(body, "title", " "),
            with(body, "title", "x".repeat(121)),
            with(body, "title", "🚀".repeat(121)),
            with(body, "description", "x".repeat(2001)),
            with(body, "affected_lines", List.of()),
            with(body, "affected_lines", Collections.nCopies(21, "R1")),
            with(body, "affected_lines", List.of("R1", "R1")),
            with(body, "affected_lines", List.of(marker)),
            with(body, "approved_by", "x".repeat(201)),
            with(body, "approved_by", ""),
            with(body, "approval_ref", marker),
            with(body, "tenant_id", null));
    for (var candidate : invalid) {
      var response =
          mvc.perform(
                  post(PATH)
                      .header("Authorization", "Bearer " + TOKEN)
                      .header("Idempotency-Key", UUID.randomUUID().toString())
                      .contentType(MediaType.APPLICATION_JSON)
                      .content(mapper.writeValueAsBytes(candidate)))
              .andReturn()
              .getResponse();
      assertThat(response.getStatus()).as(candidate.toString()).isEqualTo(400);
      assertThat(response.getContentAsString()).isEqualTo(INVALID);
    }
    var malformed =
        mvc.perform(
                post(PATH)
                    .header("Authorization", "Bearer " + TOKEN)
                    .header("Idempotency-Key", "malformed")
                    .contentType(MediaType.APPLICATION_JSON)
                    .content("{\"title\":\"" + marker))
            .andReturn()
            .getResponse();
    assertThat(malformed.getStatus()).isEqualTo(400);
    assertThat(malformed.getContentAsString()).isEqualTo(INVALID);
    call(post(PATH), TOKEN, body, null, 400);
    assertThat(call(post(PATH), TOKEN, body, "bad key " + marker, 400).toString())
        .doesNotContain(marker);
    call(post(PATH), TOKEN, body(UUID.randomUUID(), hex()), "unknown-tenant", 404);
    assertThat(count("SELECT count(*) FROM commerce.support_tickets WHERE tenant_id=?", tenant))
        .isZero();
    // Limits count code points, as the mesh contract does, not UTF-16 units.
    var rocket = with(body, "title", "🚀".repeat(120));
    call(post(PATH), TOKEN, rocket, "code-points", 201);
    var approver = with(body(tenant, hex()), "approved_by", "x".repeat(200));
    call(post(PATH), TOKEN, approver, "approver-limit", 201);
    for (var lookup :
        List.of(
            get(PATH).param("tenant_id", tenant.toString()).param("external_ref", marker),
            get(PATH)
                .param("tenant_id", tenant.toString())
                .param("external_ref", hex().toUpperCase()),
            get(PATH).param("tenant_id", tenant.toString()),
            get(PATH).param("tenant_id", marker).param("external_ref", hex()))) {
      var response =
          mvc.perform(lookup.header("Authorization", "Bearer " + TOKEN)).andReturn().getResponse();
      assertThat(response.getStatus()).isEqualTo(400);
      assertThat(response.getContentAsString()).isEqualTo(INVALID);
    }
  }

  @Test
  void anyFailureRollsBackTicketEventAndReservation() throws Exception {
    // The first trigger fails the event insert; the second fails after the event was written.
    for (String table : List.of("outbox", "idempotency")) {
      String ref = hex();
      try (var migration =
              java.sql.DriverManager.getConnection(
                  DB.getJdbcUrl(), "legacy_migrator", MIGRATION_PASSWORD);
          var ddl = migration.createStatement()) {
        ddl.execute(
            "CREATE FUNCTION commerce.reject_ticket_test() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'Injected failure' USING ERRCODE='23514'; END $$");
        try {
          ddl.execute(
              "CREATE TRIGGER reject_ticket_test BEFORE "
                  + (table.equals("outbox") ? "INSERT" : "UPDATE")
                  + " ON commerce."
                  + table
                  + " FOR EACH ROW EXECUTE FUNCTION commerce.reject_ticket_test()");
          call(post(PATH), TOKEN, body(tenant, ref), "rollback-" + table, 409);
        } finally {
          ddl.execute("DROP TRIGGER IF EXISTS reject_ticket_test ON commerce." + table);
          ddl.execute("DROP FUNCTION commerce.reject_ticket_test()");
        }
      }
      assertThat(count("SELECT count(*) FROM commerce.support_tickets WHERE external_ref=?", ref))
          .isZero();
      assertThat(count("SELECT count(*) FROM commerce.idempotency WHERE tenant_id=?", tenant))
          .isZero();
      assertThat(eventCount()).isZero();
    }
  }

  @Test
  void concurrentDeliveriesOpenExactlyOneTicket() throws Exception {
    var body = mapper.writeValueAsBytes(body(tenant, hex()));
    var start = new CountDownLatch(1);
    try (var pool = Executors.newFixedThreadPool(2)) {
      var results = new ArrayList<java.util.concurrent.Future<Integer>>();
      for (String key : List.of("race-a", "race-b"))
        results.add(
            pool.submit(
                () -> {
                  start.await();
                  return mvc.perform(
                          post(PATH)
                              .header("Authorization", "Bearer " + TOKEN)
                              .header("Idempotency-Key", key)
                              .contentType(MediaType.APPLICATION_JSON)
                              .content(body))
                      .andReturn()
                      .getResponse()
                      .getStatus();
                }));
      start.countDown();
      var statuses = new ArrayList<Integer>();
      for (var result : results) statuses.add(result.get());
      assertThat(statuses).containsExactlyInAnyOrder(201, 200);
    }
    assertThat(count("SELECT count(*) FROM commerce.support_tickets WHERE tenant_id=?", tenant))
        .isEqualTo(1);
    assertThat(eventCount()).isEqualTo(1);
  }
}
