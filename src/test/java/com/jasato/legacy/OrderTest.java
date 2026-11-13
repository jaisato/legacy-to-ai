package com.jasato.legacy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;

@SpringBootTest
@AutoConfigureMockMvc
class OrderTest extends CommerceTestSupport {
  JsonNode order(JsonNode product, int quantity) throws Exception {
    return call(
        post("/api/v1/orders"),
        owner,
        orderBody(customer, product.get("id").asText(), quantity),
        UUID.randomUUID().toString(),
        200);
  }

  @Test
  void orderUsesPurchaseSnapshotAndCurrentStock() throws Exception {
    var p = product(5);
    var o = order(p, 2);
    assertThat(o.get("total").decimalValue()).isEqualByComparingTo("38.50");
    assertThat(o.get("status").asText()).isEqualTo("CREATED");
    assertThat(o.get("lines").get(0).get("productName").asText()).isEqualTo("Original product");
    var current = call(get("/api/v1/products/" + p.get("id").asText()), admin, null, null, 200);
    assertThat(current.get("stock").asInt()).isEqualTo(3);
    call(
        put("/api/v1/products/" + p.get("id").asText()),
        admin,
        Map.of(
            "version",
            current.get("version").asLong(),
            "sku",
            p.get("sku").asText(),
            "name",
            "Different now",
            "description",
            "Changed",
            "price",
            100,
            "stock",
            3),
        "change-catalog",
        200);
    var historical = call(get("/api/v1/orders/" + o.get("id").asText()), owner, null, null, 200);
    assertThat(historical.get("total").decimalValue()).isEqualByComparingTo("38.50");
    assertThat(historical.get("lines").get(0).get("unitPrice").decimalValue())
        .isEqualByComparingTo("19.25");
    assertThat(historical.get("lines").get(0).get("productName").asText())
        .isEqualTo("Original product");
  }

  @Test
  void duplicateOrderDoesNotReserveStockAgain() throws Exception {
    var p = product(3);
    var body = orderBody(customer, p.get("id").asText(), 2);
    var first = call(post("/api/v1/orders"), owner, body, "stable-order", 200);
    var count = eventCount();
    assertThat(call(post("/api/v1/orders"), owner, body, "stable-order", 200)).isEqualTo(first);
    assertThat(eventCount()).isEqualTo(count);
    assertThat(
            call(get("/api/v1/products/" + p.get("id").asText()), admin, null, null, 200)
                .get("stock")
                .asInt())
        .isEqualTo(1);
  }

  @Test
  void insufficientStockRollsBackEveryLineAndOutbox() throws Exception {
    var first = product(5);
    var second = product(0);
    var count = eventCount();
    var body =
        Map.of(
            "customerId",
            customer,
            "lines",
            List.of(
                Map.of("productId", first.get("id").asText(), "quantity", 1),
                Map.of("productId", second.get("id").asText(), "quantity", 1)));
    call(post("/api/v1/orders"), owner, body, "insufficient", 409);
    assertThat(eventCount()).isEqualTo(count);
    assertThat(
            call(get("/api/v1/products/" + first.get("id").asText()), admin, null, null, 200)
                .get("stock")
                .asInt())
        .isEqualTo(5);
    assertThat(call(get("/api/v1/orders"), owner, null, null, 200)).isEmpty();
  }

  @Test
  void concurrentOrdersCannotOversell() throws Exception {
    var p = product(1);
    var body = mapper.writeValueAsBytes(orderBody(customer, p.get("id").asText(), 1));
    var start = new CountDownLatch(1);
    var ready = new CountDownLatch(2);
    var requests =
        java.util.stream.IntStream.range(0, 2)
            .mapToObj(
                index ->
                    CompletableFuture.supplyAsync(
                        () -> {
                          ready.countDown();
                          try {
                            if (!start.await(10, TimeUnit.SECONDS))
                              throw new IllegalStateException("start timeout");
                            return mvc.perform(
                                    post("/api/v1/orders")
                                        .header("Authorization", "Bearer " + owner)
                                        .header("Idempotency-Key", "race-" + index)
                                        .contentType(MediaType.APPLICATION_JSON)
                                        .content(body))
                                .andReturn()
                                .getResponse()
                                .getStatus();
                          } catch (Exception exception) {
                            throw new IllegalStateException(exception);
                          }
                        }))
            .toList();
    assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
    start.countDown();
    assertThat(
            List.of(
                requests.get(0).get(20, TimeUnit.SECONDS),
                requests.get(1).get(20, TimeUnit.SECONDS)))
        .containsExactlyInAnyOrder(200, 409);
    assertThat(
            call(get("/api/v1/products/" + p.get("id").asText()), admin, null, null, 200)
                .get("stock")
                .asInt())
        .isZero();
    assertThat(call(get("/api/v1/orders"), owner, null, null, 200).size()).isEqualTo(1);
  }

  @Test
  void cancellationRestoresStockOnlyOnce() throws Exception {
    var p = product(3);
    var o = order(p, 2);
    var path = "/api/v1/orders/" + o.get("id").asText() + "/status";
    var cancelled =
        call(put(path), operator, Map.of("version", 1, "status", "CANCELLED"), "cancel-order", 200);
    assertThat(cancelled.get("version").asInt()).isEqualTo(2);
    assertThat(
            call(
                put(path),
                operator,
                Map.of("version", 1, "status", "CANCELLED"),
                "cancel-order",
                200))
        .isEqualTo(cancelled);
    call(put(path), operator, Map.of("version", 2, "status", "CONFIRMED"), "resurrect-order", 409);
    assertThat(
            call(get("/api/v1/products/" + p.get("id").asText()), admin, null, null, 200)
                .get("stock")
                .asInt())
        .isEqualTo(3);
  }

  @Test
  void orderStateMachineAndPermissions() throws Exception {
    var o = order(product(3), 1);
    var path = "/api/v1/orders/" + o.get("id").asText() + "/status";
    call(put(path), owner, Map.of("version", 1, "status", "CONFIRMED"), "forbidden-state", 403);
    call(put(path), admin, Map.of("version", 99, "status", "CONFIRMED"), "stale-state", 409);
    call(put(path), admin, Map.of("version", 1, "status", "SHIPPED"), "skip-state", 409);
    call(put(path), admin, Map.of("version", 1, "status", "UNKNOWN"), "invalid-state", 400);
    call(put(path), admin, Map.of("version", 1, "status", "CONFIRMED"), "confirm-state", 200);
    call(put(path), admin, Map.of("version", 2, "status", "SHIPPED"), "ship-state", 200);
    call(put(path), admin, Map.of("version", 3, "status", "CANCELLED"), "cancel-shipped", 409);
  }

  @Test
  void customersCannotReadOrCreateOrdersForOthers() throws Exception {
    var p = product(4);
    var o = order(p, 1);
    call(get("/api/v1/orders/" + o.get("id").asText()), stranger, null, null, 404);
    call(get("/api/v1/orders/" + o.get("id").asText()), otherTenant, null, null, 404);
    assertThat(call(get("/api/v1/orders"), stranger, null, null, 200)).isEmpty();
    assertThat(call(get("/api/v1/orders"), operator, null, null, 200).size()).isEqualTo(1);
    call(
        post("/api/v1/orders"),
        owner,
        orderBody(otherCustomer, p.get("id").asText(), 1),
        "other-customer",
        403);
    call(
        post("/api/v1/orders"),
        otherTenant,
        orderBody(customer, p.get("id").asText(), 1),
        "other-tenant",
        404);
    call(get("/api/v1/orders/" + UUID.randomUUID()), admin, null, null, 404);
  }

  @Test
  void invalidOrderLinesAreRejectedAtomically() throws Exception {
    var p = product(3);
    var id = p.get("id").asText();
    call(
        post("/api/v1/orders"),
        owner,
        Map.of("customerId", customer, "lines", List.of()),
        "empty-lines",
        400);
    call(post("/api/v1/orders"), owner, orderBody(customer, id, 0), "zero-quantity", 400);
    call(
        post("/api/v1/orders"),
        owner,
        Map.of(
            "customerId",
            customer,
            "lines",
            List.of(
                Map.of("productId", id, "quantity", 1), Map.of("productId", id, "quantity", 1))),
        "duplicate-lines",
        400);
    call(
        post("/api/v1/orders"),
        owner,
        orderBody(customer, UUID.randomUUID().toString(), 1),
        "unknown-product",
        404);
    call(
        delete("/api/v1/products/" + id).param("version", "1"), admin, null, "delete-product", 200);
    call(post("/api/v1/orders"), owner, orderBody(customer, id, 1), "deleted-product", 404);
    assertThat(call(get("/api/v1/orders"), owner, null, null, 200)).isEmpty();
  }

  @Test
  void paginationAndMalformedInputAreBounded() throws Exception {
    for (String resource : List.of("products", "customers", "orders")) {
      for (String limit : List.of("0", "201")) {
        call(get("/api/v1/" + resource).param("limit", limit), admin, null, null, 400);
      }
      for (String offset : List.of("-1", "1000001")) {
        call(get("/api/v1/" + resource).param("offset", offset), admin, null, null, 400);
      }
    }
    call(get("/api/v1/products/not-a-uuid"), admin, null, null, 400);
    call(get("/api/v1/products").param("offset", "1"), admin, null, null, 200);
  }

  @Test
  void deliveredOrdersAreTerminalAndDeletedCustomersCannotOrder() throws Exception {
    var p = product(5);
    var o = order(p, 1);
    var path = "/api/v1/orders/" + o.get("id").asText() + "/status";
    call(put(path), admin, Map.of("version", 1, "status", "CONFIRMED"), "confirmed", 200);
    call(put(path), admin, Map.of("version", 2, "status", "SHIPPED"), "shipped", 200);
    call(put(path), admin, Map.of("version", 3, "status", "DELIVERED"), "delivered", 200);
    call(put(path), admin, Map.of("version", 4, "status", "CANCELLED"), "cancel-delivered", 409);
    call(
        delete("/api/v1/customers/" + customer).param("version", "1"),
        admin,
        null,
        "delete-customer",
        200);
    call(
        post("/api/v1/orders"),
        admin,
        orderBody(customer, p.get("id").asText(), 1),
        "deleted-customer-order",
        404);
    call(get("/api/v1/orders/" + o.get("id").asText()), owner, null, null, 401);
  }

  @Test
  void cancelledOrderDoesNotResurrectDeletedProduct() throws Exception {
    var p = product(4);
    var o = order(p, 2);
    var id = p.get("id").asText();
    var current = call(get("/api/v1/products/" + id), admin, null, null, 200);
    call(
        delete("/api/v1/products/" + id).param("version", current.get("version").asText()),
        admin,
        null,
        "delete-ordered-product",
        200);
    call(
        put("/api/v1/orders/" + o.get("id").asText() + "/status"),
        admin,
        Map.of("version", 1, "status", "CANCELLED"),
        "cancel-deleted-product",
        200);
    call(get("/api/v1/products/" + id), owner, null, null, 404);
    assertThat(
            jdbc.queryForObject(
                "SELECT payload->>'event_type' FROM commerce.outbox WHERE payload->>'aggregate_id'=? ORDER BY (payload->>'aggregate_version')::bigint DESC LIMIT 1",
                String.class,
                id))
        .isEqualTo("product.deleted");
  }

  @Test
  void concurrentDuplicateIdempotencyKeysCommitOneOrder() throws Exception {
    var p = product(3);
    var body = mapper.writeValueAsBytes(orderBody(customer, p.get("id").asText(), 2));
    var start = new CountDownLatch(1);
    var ready = new CountDownLatch(2);
    var requests =
        java.util.stream.IntStream.range(0, 2)
            .mapToObj(
                index ->
                    CompletableFuture.supplyAsync(
                        () -> {
                          ready.countDown();
                          try {
                            if (!start.await(10, TimeUnit.SECONDS))
                              throw new IllegalStateException("start timeout");
                            var response =
                                mvc.perform(
                                        post("/api/v1/orders")
                                            .header("Authorization", "Bearer " + owner)
                                            .header("Idempotency-Key", "same-concurrent-order")
                                            .contentType(MediaType.APPLICATION_JSON)
                                            .content(body))
                                    .andReturn()
                                    .getResponse();
                            assertThat(response.getStatus()).isEqualTo(200);
                            return mapper.readTree(response.getContentAsByteArray());
                          } catch (Exception exception) {
                            throw new IllegalStateException(exception);
                          }
                        }))
            .toList();
    assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
    start.countDown();
    assertThat(requests.get(0).get(20, TimeUnit.SECONDS))
        .isEqualTo(requests.get(1).get(20, TimeUnit.SECONDS));
    assertThat(
            call(get("/api/v1/products/" + p.get("id").asText()), admin, null, null, 200)
                .get("stock")
                .asInt())
        .isEqualTo(1);
    assertThat(call(get("/api/v1/orders"), owner, null, null, 200).size()).isEqualTo(1);
  }

  @Test
  void nullOrderLineIsRejectedBeforeDomainExecution() throws Exception {
    call(
        post("/api/v1/orders"),
        owner,
        Map.of("customerId", customer, "lines", java.util.Arrays.asList((Object) null)),
        "null-order-line",
        400);
    assertThat(eventCount()).isZero();
    assertThat(call(get("/api/v1/orders"), owner, null, null, 200)).isEmpty();
  }

  @Test
  void createAndCancelUseConsistentLockOrderAcrossUuidSignBoundary() throws Exception {
    UUID first = new UUID(0, UUID.randomUUID().getLeastSignificantBits());
    UUID second = new UUID(Long.MIN_VALUE, UUID.randomUUID().getLeastSignificantBits());
    for (UUID id : List.of(first, second)) {
      jdbc.update(
          "INSERT INTO commerce.products(id,tenant_id,sku,name,description,price,stock,version) VALUES (?,?,?,?,?,1.00,10,1)",
          id,
          tenant,
          id.toString(),
          "Lock ordering fixture",
          "Synthetic");
    }
    var lines =
        List.of(
            Map.of("productId", second, "quantity", 1), Map.of("productId", first, "quantity", 1));
    var original =
        call(
            post("/api/v1/orders"),
            admin,
            Map.of("customerId", customer, "lines", lines),
            "lock-original",
            200);
    try (var migration =
            java.sql.DriverManager.getConnection(
                DB.getJdbcUrl(), "legacy_migrator", MIGRATION_PASSWORD);
        var ddl = migration.createStatement();
        var monitor =
            java.sql.DriverManager.getConnection(
                DB.getJdbcUrl(), DB.getUsername(), DB.getPassword());
        var activity = monitor.createStatement()) {
      ddl.setQueryTimeout(10);
      activity.setQueryTimeout(5);
      // Delay only this cancellation after its first row lock. PostgreSQL orders UUIDs
      // unsigned; Java UUID natural ordering is signed. This exposes inconsistent locks.
      ddl.execute(
          "CREATE FUNCTION commerce.delay_test_restock() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.id='"
              + first
              + "'::uuid AND NEW.stock>OLD.stock THEN PERFORM pg_sleep(2); END IF; RETURN NEW; END $$");
      try {
        ddl.execute(
            "CREATE TRIGGER delay_test_restock BEFORE UPDATE ON commerce.products FOR EACH ROW EXECUTE FUNCTION commerce.delay_test_restock()");
        var cancellation =
            CompletableFuture.supplyAsync(
                () -> {
                  try {
                    return call(
                        put("/api/v1/orders/" + original.get("id").asText() + "/status"),
                        admin,
                        Map.of("version", 1, "status", "CANCELLED"),
                        "lock-cancel",
                        200);
                  } catch (Exception failure) {
                    throw new IllegalStateException(failure);
                  }
                });
        boolean sleeping = false;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!sleeping && System.nanoTime() < deadline) {
          try (var rows =
              activity.executeQuery(
                  "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event='PgSleep'")) {
            rows.next();
            sleeping = rows.getInt(1) > 0;
          }
          if (!sleeping) Thread.sleep(10);
        }
        assertThat(sleeping).as("Cancellation reached the controlled first-lock delay").isTrue();
        var creation =
            CompletableFuture.supplyAsync(
                () -> {
                  try {
                    return call(
                        post("/api/v1/orders"),
                        admin,
                        Map.of("customerId", otherCustomer, "lines", lines),
                        "lock-new-order",
                        200);
                  } catch (Exception failure) {
                    throw new IllegalStateException(failure);
                  }
                });
        assertThat(cancellation.get(15, TimeUnit.SECONDS).get("status").asText())
            .isEqualTo("CANCELLED");
        assertThat(creation.get(15, TimeUnit.SECONDS).get("status").asText()).isEqualTo("CREATED");
        for (UUID id : List.of(first, second)) {
          assertThat(
                  jdbc.queryForObject(
                      "SELECT stock FROM commerce.products WHERE id=?", Integer.class, id))
              .isEqualTo(9);
        }
      } finally {
        ddl.execute("DROP TRIGGER IF EXISTS delay_test_restock ON commerce.products");
        ddl.execute("DROP FUNCTION commerce.delay_test_restock()");
      }
    }
  }
}
