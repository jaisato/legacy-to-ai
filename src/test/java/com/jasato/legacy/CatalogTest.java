package com.jasato.legacy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;

import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest
@AutoConfigureMockMvc
class CatalogTest extends CommerceTestSupport {
  @Test
  void productLifecycleAndCurrentVersion() throws Exception {
    var p = product(4);
    var id = p.get("id").asText();
    assertThat(p.get("version").asLong()).isEqualTo(1);
    var updated =
        call(
            put("/api/v1/products/" + id),
            operator,
            Map.of(
                "version",
                1,
                "sku",
                p.get("sku").asText(),
                "name",
                "Updated product",
                "description",
                "Changed",
                "price",
                "20.10",
                "stock",
                7),
            "update-1",
            200);
    assertThat(updated.get("version").asLong()).isEqualTo(2);
    assertThat(call(get("/api/v1/products/" + id), owner, null, null, 200).get("name").asText())
        .isEqualTo("Updated product");
    assertThat(call(get("/api/v1/products"), owner, null, null, 200).size()).isEqualTo(1);
    call(delete("/api/v1/products/" + id).param("version", "2"), admin, null, "delete-1", 200);
    call(get("/api/v1/products/" + id), admin, null, null, 404);
    assertThat(call(get("/api/v1/products"), owner, null, null, 200)).isEmpty();
    assertThat(
            jdbc.queryForObject(
                "SELECT deleted FROM commerce.products WHERE id=?::uuid", Boolean.class, id))
        .isTrue();
    assertThat(eventCount()).isEqualTo(3);
  }

  @Test
  void duplicateMutationReplaysWithoutNewEventAndChangedPayloadConflicts() throws Exception {
    var body = productBody(4);
    var first = call(post("/api/v1/products"), admin, body, "stable-key", 200);
    assertThat(call(post("/api/v1/products"), admin, body, "stable-key", 200)).isEqualTo(first);
    call(post("/api/v1/products"), admin, productBody(5), "stable-key", 409);
    assertThat(eventCount()).isEqualTo(1);
  }

  @Test
  void idempotencyIsScopedToPrincipalAndRoute() throws Exception {
    call(post("/api/v1/products"), admin, productBody(2), "same-key", 200);
    call(post("/api/v1/products"), operator, productBody(2), "same-key", 200);
    call(
        post("/api/v1/customers"),
        admin,
        Map.of("name", "New person", "email", "new@example.test"),
        "same-key",
        200);
    assertThat(eventCount()).isEqualTo(3);
  }

  @Test
  void invalidKeysAndValidationDoNotMutate() throws Exception {
    call(post("/api/v1/products"), admin, productBody(1), null, 400);
    call(post("/api/v1/products"), admin, productBody(1), "bad key", 400);
    call(post("/api/v1/products"), admin, productBody(1), "x".repeat(129), 400);
    call(post("/api/v1/products"), admin, productBody(-1), "negative-stock", 400);
    call(
        post("/api/v1/products"),
        admin,
        Map.of("sku", "x", "name", "", "description", "", "price", -1, "stock", 1),
        "invalid-fields",
        400);
    call(
        post("/api/v1/customers"),
        admin,
        Map.of("name", "", "email", "invalid"),
        "invalid-customer",
        400);
    assertThat(eventCount()).isZero();
  }

  @Test
  void roleAndTenantBoundariesHideObjects() throws Exception {
    var p = product(2);
    call(get("/api/v1/products/" + p.get("id").asText()), otherTenant, null, null, 404);
    call(
        put("/api/v1/products/" + p.get("id").asText()),
        otherTenant,
        Map.of(
            "version",
            1,
            "sku",
            "new",
            "name",
            "new",
            "description",
            "new",
            "price",
            1,
            "stock",
            1),
        "foreign-update",
        404);
    call(post("/api/v1/products"), owner, productBody(2), "forbidden", 403);
    call(get("/api/v1/customers"), owner, null, null, 403);
    call(get("/api/v1/customers/" + customer), owner, null, null, 200);
    call(get("/api/v1/customers/" + otherCustomer), owner, null, null, 404);
    call(get("/api/v1/customers/" + customer), otherTenant, null, null, 404);
    call(get("/api/v1/products/" + UUID.randomUUID()), admin, null, null, 404);
  }

  @Test
  void staleProductMutationsConflict() throws Exception {
    var p = product(2);
    var path = "/api/v1/products/" + p.get("id").asText();
    call(
        put(path),
        admin,
        Map.of(
            "version",
            99,
            "sku",
            "other",
            "name",
            "other",
            "description",
            "other",
            "price",
            1,
            "stock",
            1),
        "stale-update",
        409);
    call(delete(path).param("version", "99"), admin, null, "stale-delete", 409);
    assertThat(eventCount()).isEqualTo(1);
  }

  @Test
  void duplicateSkuRollsBack() throws Exception {
    var body = productBody(2);
    call(post("/api/v1/products"), admin, body, "first", 200);
    call(post("/api/v1/products"), admin, body, "duplicate", 409);
    assertThat(eventCount()).isEqualTo(1);
  }

  @Test
  void customerLifecycleEmitsOnlyNotificationMetadata() throws Exception {
    var c =
        call(
            post("/api/v1/customers"),
            operator,
            Map.of("name", "Private synthetic name", "email", "sensitive@example.test"),
            "create-person",
            200);
    var id = c.get("id").asText();
    assertThat(call(get("/api/v1/customers"), admin, null, null, 200).size()).isEqualTo(3);
    call(
        put("/api/v1/customers/" + id),
        admin,
        Map.of("version", 1, "name", "Changed private name", "email", "changed@example.test"),
        "update-person",
        200);
    call(
        put("/api/v1/customers/" + id),
        admin,
        Map.of("version", 1, "name", "stale", "email", "stale@example.test"),
        "stale-person",
        409);
    call(
        delete("/api/v1/customers/" + id).param("version", "1"),
        admin,
        null,
        "stale-person-delete",
        409);
    call(
        delete("/api/v1/customers/" + id).param("version", "2"), admin, null, "delete-person", 200);
    call(get("/api/v1/customers/" + id), admin, null, null, 404);
    var events =
        jdbc.queryForList(
            "SELECT payload::text FROM commerce.outbox WHERE payload->>'tenant_id'=?",
            String.class,
            tenant.toString());
    assertThat(events).hasSize(3);
    try (var schemaStream = Files.newInputStream(Path.of("contracts/event-v2.schema.json"))) {
      var schema =
          JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012).getSchema(schemaStream);
      for (String event : events) {
        assertThat(schema.validate(mapper.readTree(event))).isEmpty();
        assertThat(event).doesNotContain("@example.test", "Private synthetic", "Changed private");
      }
    }
  }

  @Test
  void outboxFailureRollsBackBusinessRowAndIdempotencyReservation() throws Exception {
    int before = eventCount();
    try (var migration =
            java.sql.DriverManager.getConnection(
                DB.getJdbcUrl(), "legacy_migrator", MIGRATION_PASSWORD);
        var ddl = migration.createStatement()) {
      ddl.execute(
          "CREATE FUNCTION commerce.reject_test_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'Injected outbox constraint failure' USING ERRCODE='23514'; END $$");
      try {
        ddl.execute(
            "CREATE TRIGGER reject_test_outbox BEFORE INSERT ON commerce.outbox FOR EACH ROW EXECUTE FUNCTION commerce.reject_test_outbox()");
        call(post("/api/v1/products"), admin, productBody(3), "reject-outbox", 409);
        assertThat(
                jdbc.queryForObject(
                    "SELECT count(*) FROM commerce.products WHERE tenant_id=?",
                    Integer.class,
                    tenant))
            .isZero();
        assertThat(
                jdbc.queryForObject(
                    "SELECT count(*) FROM commerce.idempotency WHERE tenant_id=? AND user_id=? AND key=?",
                    Integer.class,
                    tenant,
                    adminUser,
                    "reject-outbox"))
            .isZero();
        assertThat(eventCount()).isEqualTo(before);
      } finally {
        ddl.execute("DROP TRIGGER IF EXISTS reject_test_outbox ON commerce.outbox");
        ddl.execute("DROP FUNCTION commerce.reject_test_outbox()");
      }
    }
  }

  @org.junit.jupiter.api.Test
  @org.junit.jupiter.api.extension.ExtendWith(
      org.springframework.boot.test.system.OutputCaptureExtension.class)
  void invalidPersonalFieldsAreNotLogged(org.springframework.boot.test.system.CapturedOutput output)
      throws Exception {
    String privateInput = "private-address-without-an-at-sign";
    call(
        post("/api/v1/customers"),
        admin,
        Map.of("name", "Private customer", "email", privateInput),
        "private-validation",
        400);
    org.assertj.core.api.Assertions.assertThat(output.getAll()).doesNotContain(privateInput);
  }
}
