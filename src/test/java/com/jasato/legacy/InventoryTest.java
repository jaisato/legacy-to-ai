package com.jasato.legacy;

import static org.assertj.core.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;

import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

class InventoryTest extends CommerceTestSupport {
  static final String ADMIN_TOKEN = UUID.randomUUID().toString(),
      SERVICE_TOKEN = UUID.randomUUID().toString();

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry p) {
    p.add("index.admin-token", () -> ADMIN_TOKEN);
    p.add("index.service-token", () -> SERVICE_TOKEN);
  }

  @BeforeEach
  void clean() {
    jdbc.update("DELETE FROM commerce.projection_inventory_items");
    jdbc.update("DELETE FROM commerce.projection_inventory_runs");
  }

  @Test
  void immutablePagesSurviveNewRandomIdsAndDeletesAndRetry() throws Exception {
    // More than one page in this tenant makes the pagination regression deterministic,
    // regardless of test execution order or randomly generated tenant identifiers.
    jdbc.update(
        "INSERT INTO commerce.customers(id,tenant_id,name,email,version) SELECT gen_random_uuid(),?,'pagination filler','pagination@example.test',1 FROM generate_series(1,201)",
        tenant);
    var product = product(3);
    UUID run = UUID.randomUUID();
    String path = "/internal/v1/inventory/" + run;
    call(put(path), null, null, null, 401);
    call(put(path), SERVICE_TOKEN, null, null, 401);
    call(put(path), admin, null, null, 401);
    var created = call(put(path), ADMIN_TOKEN, null, null, 200);
    int count = created.path("item_count").asInt();
    var first = call(get(path).param("limit", "1"), ADMIN_TOKEN, null, null, 200);
    jdbc.update(
        "UPDATE commerce.products SET deleted=true,version=2 WHERE id=?",
        UUID.fromString(product.path("id").asText()));
    var later = product(4);
    UUID behind = UUID.fromString("00000000-0000-0000-0000-000000000001");
    UUID firstTenant = UUID.fromString(first.path("items").get(0).path("tenant_id").asText());
    jdbc.update(
        "INSERT INTO commerce.customers(id,tenant_id,name,email,version) VALUES(?,?,'Behind cursor','synthetic@example.test',1)",
        behind,
        firstTenant);

    var items = new ArrayList<com.fasterxml.jackson.databind.JsonNode>();
    items.add(first.path("items").get(0));
    long cursor = 1;
    while (true) {
      var page =
          call(
              get(path).param("after", Long.toString(cursor)).param("limit", "1"),
              ADMIN_TOKEN,
              null,
              null,
              200);
      if (page.path("items").isEmpty()) break;
      items.add(page.path("items").get(0));
      cursor++;
    }
    assertThat(items).hasSize(count);
    assertThat(items)
        .noneMatch(i -> i.path("aggregate_id").asText().equals(later.path("id").asText()));
    assertThat(items)
        .anyMatch(
            i ->
                i.path("aggregate_id").asText().equals(product.path("id").asText())
                    && i.path("aggregate_version").asLong() == 1
                    && !i.path("deleted").asBoolean());
    assertThat(items).noneMatch(i -> i.path("aggregate_id").asText().equals(behind.toString()));
    String freshPath = "/internal/v1/inventory/" + UUID.randomUUID();
    call(put(freshPath), ADMIN_TOKEN, null, null, 200);
    var fresh = new ArrayList<com.fasterxml.jackson.databind.JsonNode>();
    long freshCursor = 0;
    while (true) {
      var page =
          call(
                  get(freshPath).param("after", Long.toString(freshCursor)).param("limit", "200"),
                  ADMIN_TOKEN,
                  null,
                  null,
                  200)
              .path("items");
      if (page.isEmpty()) break;
      page.forEach(fresh::add);
      freshCursor = page.get(page.size() - 1).path("position").asLong();
    }
    assertThat(fresh.size()).isGreaterThan(200);
    assertThat(fresh).anyMatch(i -> i.path("aggregate_id").asText().equals(behind.toString()));
    assertThat(fresh)
        .anyMatch(i -> i.path("aggregate_id").asText().equals(later.path("id").asText()));
    assertThat(fresh)
        .anyMatch(
            i ->
                i.path("aggregate_id").asText().equals(product.path("id").asText())
                    && i.path("aggregate_version").asLong() == 2
                    && i.path("deleted").asBoolean());
    assertThat(items.toString())
        .doesNotContain("@example.test", "Original product", "Synthetic customer");
    assertThat(call(put(path), ADMIN_TOKEN, null, null, 200).path("item_count").asInt())
        .isEqualTo(count);
    for (String after : List.of("-1", Integer.toString(count + 1)))
      call(get(path).param("after", after), ADMIN_TOKEN, null, null, 400);
    for (String limit : List.of("0", "201"))
      call(get(path).param("limit", limit), ADMIN_TOKEN, null, null, 400);
    call(get("/internal/v1/inventory/" + UUID.randomUUID()), ADMIN_TOKEN, null, null, 404);
    jdbc.update(
        "UPDATE commerce.projection_inventory_runs SET expires_at=now()-interval '1 second' WHERE id=?",
        run);
    call(get(path), ADMIN_TOKEN, null, null, 410);
    call(put(path), ADMIN_TOKEN, null, null, 410);
    call(put("/internal/v1/inventory/" + UUID.randomUUID()), ADMIN_TOKEN, null, null, 200);
    call(
        put(path),
        ADMIN_TOKEN,
        null,
        null,
        410); // expired identity cannot silently re-snapshot after cleanup
  }

  @Test
  void snapshotLimitsAreExplicitAndAtomic() throws Exception {
    for (int i = 0; i < 16; i++)
      jdbc.update(
          "INSERT INTO commerce.projection_inventory_runs(id) VALUES(?)", UUID.randomUUID());
    call(put("/internal/v1/inventory/" + UUID.randomUUID()), ADMIN_TOKEN, null, null, 429);
    jdbc.update(
        "UPDATE commerce.projection_inventory_runs SET expires_at=now()-interval '1 second'");
    jdbc.update(
        "INSERT INTO commerce.projection_inventory_runs(id,expires_at) SELECT gen_random_uuid(),now()-interval '1 second' FROM generate_series(1,9984)");
    call(put("/internal/v1/inventory/" + UUID.randomUUID()), ADMIN_TOKEN, null, null, 429);
    jdbc.update("DELETE FROM commerce.projection_inventory_items");
    jdbc.update("DELETE FROM commerce.projection_inventory_runs");
    jdbc.update(
        "INSERT INTO commerce.customers(id,tenant_id,name,email,version) SELECT gen_random_uuid(),?,'bounded synthetic','test@example.test',1 FROM generate_series(1,100001)",
        tenant);
    try {
      call(put("/internal/v1/inventory/" + UUID.randomUUID()), ADMIN_TOKEN, null, null, 413);
      assertThat(
              jdbc.queryForObject(
                  "SELECT count(*) FROM commerce.projection_inventory_runs", Integer.class))
          .isZero();
    } finally {
      jdbc.update(
          "DELETE FROM commerce.customers WHERE tenant_id=? AND name='bounded synthetic'", tenant);
    }
  }

  @Test
  void encodedInventoryPathsNeverAcceptServiceCredential() throws Exception {
    String run = UUID.randomUUID().toString();
    for (String path :
        List.of(
            "/internal/v1/%69nventory/",
            "/internal/v1/invent%6Fry/",
            "/internal/v1/inventory%2f",
            "/internal/v1/inventory%2F",
            "/internal/v1//inventory/",
            "/internal/v1/inventory;x/")) {
      int status =
          mvc.perform(
                  put(java.net.URI.create(path + run))
                      .header("Authorization", "Bearer " + SERVICE_TOKEN))
              .andReturn()
              .getResponse()
              .getStatus();
      assertThat(status).isIn(400, 401, 403, 404);
    }
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM commerce.projection_inventory_runs", Integer.class))
        .isZero();
    call(put(java.net.URI.create("/internal/v1/%69nventory/" + run)), ADMIN_TOKEN, null, null, 200);
  }
}
