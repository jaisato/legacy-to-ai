package com.jasato.legacy;

import static org.assertj.core.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.jasato.legacy.domain.EventWriter;
import com.jasato.legacy.projection.ProjectionService;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class AnalyticsSnapshotsTest extends CommerceTestSupport {
  static final String TOKEN = UUID.randomUUID().toString(),
      INDEX_TOKEN = UUID.randomUUID().toString();
  @Autowired EventWriter events;
  @Autowired ProjectionService projections;
  @Autowired PlatformTransactionManager transactions;

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry p) {
    p.add("analytics.admin-token", () -> TOKEN);
    p.add("index.admin-token", () -> INDEX_TOKEN);
    p.add("index.service-token", () -> INDEX_TOKEN);
  }

  List<JsonNode> history(UUID id) throws Exception {
    var result = new ArrayList<JsonNode>();
    for (var body :
        jdbc.queryForList(
            "SELECT payload::text FROM commerce.outbox WHERE payload->>'aggregate_id'=? ORDER BY (payload->>'aggregate_version')::bigint",
            String.class,
            id.toString())) result.add(mapper.readTree(body));
    return result;
  }

  @Test
  void transactionalFactsPreservePurchaseHistoryAndBusinessDeletion() throws Exception {
    var product = product(5);
    UUID productId = UUID.fromString(product.path("id").asText());
    var order =
        call(
            post("/api/v1/orders"),
            owner,
            orderBody(customer, productId.toString(), 2),
            "analytics-order",
            200);
    call(
        put("/api/v1/products/" + productId),
        admin,
        Map.of(
            "version",
            2,
            "sku",
            product.path("sku").asText(),
            "name",
            "Sensitive changed name",
            "description",
            "Private description",
            "price",
            100,
            "stock",
            3),
        "analytics-price",
        200);
    call(
        put("/api/v1/orders/" + order.path("id").asText() + "/status"),
        admin,
        Map.of("version", 1, "status", "CANCELLED"),
        "analytics-cancel",
        200);
    var orders = history(UUID.fromString(order.path("id").asText()));
    assertThat(orders).hasSize(2);
    for (var event : orders) {
      assertThat(event.path("schema_version").asInt()).isEqualTo(2);
      assertThat(event.path("analytics").path("total").asText()).isEqualTo("38.50");
      assertThat(event.path("analytics").path("line_count").asInt()).isEqualTo(1);
      assertThat(event.path("analytics").path("total_quantity").asInt()).isEqualTo(2);
    }
    assertThat(orders.get(0).path("analytics").path("status").asText()).isEqualTo("CREATED");
    assertThat(orders.get(1).path("analytics").path("status").asText()).isEqualTo("CANCELLED");
    var products = history(productId);
    assertThat(products).hasSize(4);
    assertThat(products.get(0).path("analytics").path("price").asText()).isEqualTo("19.25");
    assertThat(products.get(1).path("analytics").path("stock").asInt()).isEqualTo(3);
    assertThat(products.get(3).path("analytics").path("stock").asInt()).isEqualTo(5);
    assertThat(products.get(3).path("analytics").path("price").asText()).isEqualTo("100.00");
    var created =
        call(
            post("/api/v1/customers"),
            admin,
            Map.of(
                "name", "Private analytics person", "email", "private-analytics@example.invalid"),
            "analytics-customer",
            200);
    UUID customerId = UUID.fromString(created.path("id").asText());
    assertThat(projections.get(tenant, "customer", customerId).deleted()).isTrue();
    assertThat(history(customerId).getFirst().path("analytics").path("deleted").asBoolean())
        .isFalse();
    call(
        delete("/api/v1/customers/" + customerId).param("version", "1"),
        admin,
        null,
        "analytics-delete-customer",
        200);
    call(
        delete("/api/v1/products/" + productId).param("version", "4"),
        admin,
        null,
        "analytics-delete-product",
        200);
    assertThat(history(customerId).getLast().path("analytics").path("deleted").asBoolean())
        .isTrue();
    assertThat(history(productId).getLast().path("analytics").path("deleted").asBoolean()).isTrue();
    var schema =
        JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
            .getSchema(Files.readString(Path.of("contracts/event-v2.schema.json")));
    for (String payload :
        jdbc.queryForList(
            "SELECT payload::text FROM commerce.outbox WHERE payload->>'tenant_id'=?",
            String.class,
            tenant.toString())) {
      assertThat(schema.validate(mapper.readTree(payload))).isEmpty();
      assertThat(payload)
          .doesNotContain(
              "Sensitive changed name",
              "Private description",
              "private-analytics@example.invalid",
              "Private analytics person",
              "Original product");
    }
  }

  @Test
  void baselineIsAuthorizedImmutableAndDoesNotChangeSourceVersions() throws Exception {
    var p = product(5);
    UUID id = UUID.randomUUID();
    String path = "/internal/v1/analytics/baselines/" + id;
    for (String unauthorized : List.of("", INDEX_TOKEN, admin))
      call(put(path), unauthorized, null, null, 401);
    call(get("/internal/v1/analytics/baselines/" + UUID.randomUUID()), TOKEN, null, null, 404);
    long expected =
        jdbc.queryForObject("SELECT count(*) FROM commerce.analytics_current", Long.class);
    var result = call(put(path), TOKEN, null, null, 200);
    assertThat(result.path("item_count").asLong()).isEqualTo(expected);
    assertThat(call(get(path), TOKEN, null, null, 200)).isEqualTo(result);
    assertThat(
            call(get("/api/v1/products/" + p.path("id").asText()), admin, null, null, 200)
                .path("version")
                .asInt())
        .isEqualTo(1);
    int count =
        jdbc.queryForObject(
            "SELECT count(*) FROM commerce.outbox WHERE payload->>'baseline_id'=?",
            Integer.class,
            id.toString());
    assertThat(count).isEqualTo(expected);
    var schema =
        JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
            .getSchema(
                Files.readString(Path.of("contracts/event-v2.schema.json")),
                com.networknt.schema.SchemaValidatorsConfig.builder()
                    .formatAssertionsEnabled(true)
                    .build());
    for (var payload :
        jdbc.queryForList(
            "SELECT payload::text FROM commerce.outbox WHERE payload->>'baseline_id'=?",
            String.class,
            id.toString())) assertThat(schema.validate(mapper.readTree(payload))).isEmpty();
    product(2);
    assertThat(call(put(path), TOKEN, null, null, 200)).isEqualTo(result);
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM commerce.outbox WHERE payload->>'baseline_id'=?",
                Integer.class,
                id.toString()))
        .isEqualTo(count);
    // Snapshots coexist with the original version, but duplicate ordinary mutation versions cannot.
    assertThatThrownBy(
            () ->
                jdbc.update(
                    "INSERT INTO commerce.outbox SELECT gen_random_uuid(),aggregatetype,aggregateid,type,payload,created_at FROM commerce.outbox WHERE payload->>'aggregate_id'=? AND type='product.created'",
                    p.path("id").asText()))
        .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
    assertThatThrownBy(() -> jdbc.update("DELETE FROM commerce.analytics_baselines WHERE id=?", id))
        .isInstanceOf(org.springframework.dao.DataAccessException.class);
    assertThatThrownBy(
            () ->
                jdbc.update("UPDATE commerce.analytics_baselines SET summary='{}' WHERE id=?", id))
        .isInstanceOf(org.springframework.dao.DataAccessException.class);
  }

  @Test
  void failedBaselineRollsBackEveryOutboxInsertAndCanResumeSameUuid() throws Exception {
    UUID id = UUID.randomUUID();
    try (var connection =
            DriverManager.getConnection(DB.getJdbcUrl(), "legacy_migrator", MIGRATION_PASSWORD);
        var ddl = connection.createStatement()) {
      ddl.execute(
          "CREATE FUNCTION commerce.reject_analytics_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.type LIKE '%.snapshot' THEN RAISE EXCEPTION 'Injected snapshot failure' USING ERRCODE='23514'; END IF; RETURN NEW; END $$");
      ddl.execute(
          "CREATE TRIGGER reject_analytics_snapshot BEFORE INSERT ON commerce.outbox FOR EACH ROW EXECUTE FUNCTION commerce.reject_analytics_snapshot()");
      try {
        call(put("/internal/v1/analytics/baselines/" + id), TOKEN, null, null, 409);
        assertThat(
                jdbc.queryForObject(
                    "SELECT count(*) FROM commerce.analytics_baselines WHERE id=?",
                    Integer.class,
                    id))
            .isZero();
        assertThat(
                jdbc.queryForObject(
                    "SELECT count(*) FROM commerce.outbox WHERE payload->>'baseline_id'=?",
                    Integer.class,
                    id.toString()))
            .isZero();
      } finally {
        ddl.execute("DROP TRIGGER reject_analytics_snapshot ON commerce.outbox");
        ddl.execute("DROP FUNCTION commerce.reject_analytics_snapshot()");
      }
    }
    call(put("/internal/v1/analytics/baselines/" + id), TOKEN, null, null, 200);
  }

  @Test
  void baselineHasConcurrencyAndAuditCapacityBounds() throws Exception {
    try (var connection =
            DriverManager.getConnection(DB.getJdbcUrl(), "legacy_migrator", MIGRATION_PASSWORD);
        var ddl = connection.createStatement()) {
      ddl.execute("SELECT pg_advisory_lock(7410293)");
      try {
        call(put("/internal/v1/analytics/baselines/" + UUID.randomUUID()), TOKEN, null, null, 503);
      } finally {
        ddl.execute("SELECT pg_advisory_unlock(7410293)");
      }
      ddl.execute(
          "INSERT INTO commerce.analytics_baselines SELECT md5('capacity-fixture-'||n)::uuid,now(),'{}'::jsonb FROM generate_series(1,10000) n");
      try {
        call(put("/internal/v1/analytics/baselines/" + UUID.randomUUID()), TOKEN, null, null, 429);
      } finally {
        ddl.execute(
            "DELETE FROM commerce.analytics_baselines WHERE id IN (SELECT md5('capacity-fixture-'||n)::uuid FROM generate_series(1,10000) n)");
      }
    }
  }

  @Test
  void oversizedBaselineRollsBackInsteadOfPublishingPartialInventory() throws Exception {
    UUID id = UUID.randomUUID();
    jdbc.update(
        "INSERT INTO commerce.customers SELECT gen_random_uuid(),?,'Baseline bulk fixture','bounds@example.invalid',1,false FROM generate_series(1,100001)",
        tenant);
    try {
      call(put("/internal/v1/analytics/baselines/" + id), TOKEN, null, null, 413);
      assertThat(
              jdbc.queryForObject(
                  "SELECT count(*) FROM commerce.outbox WHERE payload->>'baseline_id'=?",
                  Integer.class,
                  id.toString()))
          .isZero();
      assertThat(
              jdbc.queryForObject(
                  "SELECT count(*) FROM commerce.analytics_baselines WHERE id=?",
                  Integer.class,
                  id))
          .isZero();
    } finally {
      // Fixture teardown only: these 100001 rows have no references. Do not spend
      // minutes executing per-row foreign-key cleanup checks in this disposable DB.
      assertThat(
              jdbc.queryForObject(
                  "SELECT count(*) FROM commerce.orders o JOIN commerce.customers c ON c.tenant_id=o.tenant_id AND c.id=o.customer_id WHERE c.tenant_id=? AND c.name='Baseline bulk fixture'",
                  Long.class,
                  tenant))
          .isZero();
      try (var connection =
              DriverManager.getConnection(DB.getJdbcUrl(), DB.getUsername(), DB.getPassword());
          var setting = connection.createStatement();
          var cleanup =
              connection.prepareStatement(
                  "DELETE FROM commerce.customers WHERE tenant_id=? AND name='Baseline bulk fixture'")) {
        setting.execute("SET session_replication_role=replica");
        cleanup.setQueryTimeout(10);
        cleanup.setObject(1, tenant);
        cleanup.executeUpdate();
      }
    }
  }

  @Test
  void producerRequiresTheBusinessTransactionAndExactSourceVersion() throws Exception {
    var p = product(1);
    UUID id = UUID.fromString(p.path("id").asText());
    assertThatThrownBy(() -> events.changed(tenant, "product", id, 2, "product.updated"))
        .isInstanceOf(org.springframework.transaction.IllegalTransactionStateException.class);
    assertThatThrownBy(
            () ->
                new TransactionTemplate(transactions)
                    .execute(
                        s -> {
                          events.changed(tenant, "product", id, 2, "product.updated");
                          return null;
                        }))
        .isInstanceOf(IllegalStateException.class);
    assertThat(history(id)).hasSize(1);
  }
}
