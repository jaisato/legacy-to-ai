package com.jasato.legacy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.user;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.*;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

class ProjectionTest extends CommerceTestSupport {
  static final String SERVICE_TOKEN = UUID.randomUUID().toString() + UUID.randomUUID();
  static final AtomicReference<String> response = new AtomicReference<>("[]");
  static final AtomicReference<String> received = new AtomicReference<>();
  static final AtomicReference<String> authorization = new AtomicReference<>();
  static final AtomicReference<Runnable> duringRequest = new AtomicReference<>(() -> {});
  static HttpServer server;

  static {
    try {
      server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      server.createContext(
          "/internal/v1/search",
          exchange -> {
            authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
            received.set(
                new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            duringRequest.get().run();
            byte[] bytes = response.get().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
          });
      server.createContext(
          "/internal/v1/visibility",
          exchange -> {
            duringRequest.get().run();
            byte[] bytes = response.get().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
          });
      server.start();
    } catch (java.io.IOException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  @DynamicPropertySource
  static void searchProperties(DynamicPropertyRegistry properties) {
    properties.add("index.service-token", () -> SERVICE_TOKEN);
    properties.add(
        "index.search-base-url", () -> "http://127.0.0.1:" + server.getAddress().getPort());
  }

  @BeforeEach
  void resetSearch() {
    response.set("[]");
    duringRequest.set(() -> {});
  }

  @AfterAll
  static void stopServer() {
    server.stop(0);
  }

  String path(String type, String id) {
    return "/internal/v1/projections/" + tenant + "/" + type + "/" + id;
  }

  Map<String, Object> candidate(String type, String id, long version) {
    return Map.of(
        "aggregate_type", type, "aggregate_id", id, "aggregate_version", version, "score", 0.8);
  }

  void candidates(Object... values) throws Exception {
    response.set(mapper.writeValueAsString(values));
  }

  @org.springframework.beans.factory.annotation.Autowired
  com.jasato.legacy.projection.SourceSearchService sourceSearch;

  @Test
  void synchronizationIsScopedAndReauthorizesAfterWait() throws Exception {
    var product = product(2);
    UUID id = UUID.fromString(product.path("id").asText());
    var actor = tokens.authenticate(owner).orElseThrow();
    response.set("{\"status\":\"applied\",\"desired_version\":1,\"applied_version\":1}");
    assertThat(sourceSearch.synchronization(actor, "product", id).sourceVersion()).isEqualTo(1);
    call(get("/api/v1/synchronization/product/" + id), owner, null, null, 200);
    var order =
        call(post("/api/v1/orders"), owner, orderBody(customer, id.toString(), 1), "new", 200);
    var orderId = UUID.fromString(order.path("id").asText());
    assertThat(sourceSearch.synchronization(actor, "order", orderId).sourceVersion()).isEqualTo(1);
    org.assertj.core.api.Assertions.assertThatThrownBy(
            () ->
                sourceSearch.synchronization(
                    tokens.authenticate(stranger).orElseThrow(), "order", orderId))
        .isInstanceOf(com.jasato.legacy.domain.DomainException.class);
    org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> sourceSearch.synchronization(actor, "customer", id))
        .isInstanceOf(com.jasato.legacy.domain.DomainException.class);
    for (String invalid :
        List.of(
            "null",
            "{}",
            "{\"status\":\"applied\",\"desired_version\":-1,\"applied_version\":0}",
            "{\"status\":\"pending\",\"desired_version\":1,\"applied_version\":-1}",
            "bad json")) {
      response.set(invalid);
      org.assertj.core.api.Assertions.assertThatThrownBy(
              () -> sourceSearch.synchronization(actor, "product", id))
          .isInstanceOf(com.jasato.legacy.domain.DomainException.class);
    }
    response.set("{\"status\":\"pending\",\"desired_version\":1,\"applied_version\":0}");
    duringRequest.set(
        () -> jdbc.update("UPDATE commerce.users SET is_active=false WHERE id=?", actor.id()));
    org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> sourceSearch.synchronization(actor, "product", id))
        .isInstanceOf(com.jasato.legacy.domain.DomainException.class);
  }

  @Test
  void maximumOrderKeepsEveryPurchaseSnapshotAndExposesTypedFacts() throws Exception {
    var names = new HashMap<String, String>();
    var lines = new ArrayList<Map<String, Object>>();
    for (int i = 0; i < 100; i++) {
      String name = String.format("%03d", i) + "x".repeat(197);
      var body = new HashMap<>(productBody(1));
      body.put("name", name);
      body.put("price", new java.math.BigDecimal("1.00"));
      var product = call(post("/api/v1/products"), admin, body, UUID.randomUUID().toString(), 200);
      String id = product.path("id").asText();
      names.put(id, name);
      lines.add(Map.of("productId", id, "quantity", 1));
    }
    var order =
        call(
            post("/api/v1/orders"),
            admin,
            Map.of("customerId", customer, "lines", lines),
            UUID.randomUUID().toString(),
            200);
    String id = order.path("id").asText();
    var read = call(get("/api/v1/orders/" + id), admin, null, null, 200);
    assertThat(read.path("total").decimalValue()).isEqualByComparingTo("100.00");
    assertThat(read.path("lines").size()).isEqualTo(100);
    for (var line : read.path("lines")) {
      assertThat(line.path("productName").asText())
          .isEqualTo(names.get(line.path("productId").asText()));
      assertThat(line.path("unitPrice").decimalValue()).isEqualByComparingTo("1.00");
      assertThat(line.path("quantity").asInt()).isEqualTo(1);
    }
    var projection = call(get(path("order", id)), SERVICE_TOKEN, null, null, 200);
    assertThat(projection.path("text").asText().length()).isGreaterThan(20000);
    var facts = projection.path("facts");
    assertThat(facts.path("revision").asInt()).isEqualTo(1);
    assertThat(facts.path("order").path("lines").size()).isEqualTo(100);
    String previous = "";
    for (var line : facts.path("order").path("lines")) {
      String productId = line.path("productId").asText();
      assertThat(productId.compareTo(previous)).isPositive();
      previous = productId;
      assertThat(line.path("name").asText()).isEqualTo(names.get(productId));
    }
    assertThat(facts.toString()).doesNotContain("@example.test", "Synthetic customer");
  }

  @Test
  void dedicatedCredentialAndProjectionExcludeIdentityData() throws Exception {
    var p = product(8);
    var url = path("product", p.path("id").asText());
    call(get(url), null, null, null, 401);
    call(get(url), admin, null, null, 401);
    mvc.perform(get(url).with(user("browser-admin").roles("ADMIN")))
        .andExpect(status().isUnauthorized());
    mvc.perform(get(url).header("Authorization", "Basic irrelevant"))
        .andExpect(status().isUnauthorized());
    var projection = call(get(url), SERVICE_TOKEN, null, null, 200);
    assertThat(projection.path("text").asText()).contains("Original product", "Stock: 8");
    assertThat(projection.path("aggregate_version").asLong()).isEqualTo(1);
    assertThat(projection.path("owner_id").isNull()).isTrue();
    var customerProjection =
        call(get(path("customer", customer.toString())), SERVICE_TOKEN, null, null, 200);
    assertThat(customerProjection.path("deleted").asBoolean()).isTrue();
    assertThat(customerProjection.toString()).doesNotContain("Synthetic customer", "@example.test");
    call(get(path("unknown", customer.toString())), SERVICE_TOKEN, null, null, 400);
    call(get(path("product", UUID.randomUUID().toString())), SERVICE_TOKEN, null, null, 404);
    jdbc.update(
        "UPDATE commerce.products SET deleted=true,version=2 WHERE id=?",
        UUID.fromString(p.path("id").asText()));
    var deleted = call(get(url), SERVICE_TOKEN, null, null, 200);
    assertThat(deleted.path("deleted").asBoolean()).isTrue();
    assertThat(deleted.path("text").asText()).isEmpty();
  }

  @Test
  void currentSourceOnlyAndTenantPermissionChecks() throws Exception {
    var p = product(10);
    String id = p.path("id").asText();
    candidates(
        candidate("product", id, 1),
        candidate("product", id, 1),
        candidate("customer", customer.toString(), 1));
    var hits = call(get("/api/v1/search").param("q", "  catálogo  "), owner, null, null, 200);
    assertThat(hits.size()).isEqualTo(1);
    assertThat(hits.get(0).path("source").path("title").asText()).isEqualTo("Original product");
    assertThat(mapper.readTree(received.get()).path("tenant_id").asText())
        .isEqualTo(tenant.toString());
    assertThat(mapper.readTree(received.get()).path("query").asText()).isEqualTo("catálogo");
    assertThat(authorization.get().equals("Bearer " + SERVICE_TOKEN)).isTrue();
    assertThat(call(get("/api/v1/search").param("q", "x"), otherTenant, null, null, 200).size())
        .isZero();
    jdbc.update("UPDATE commerce.products SET version=2 WHERE id=?", UUID.fromString(id));
    assertThat(call(get("/api/v1/search").param("q", "x"), owner, null, null, 200).size()).isZero();
    candidates(candidate("product", id, 2));
    jdbc.update("UPDATE commerce.products SET deleted=true WHERE id=?", UUID.fromString(id));
    assertThat(call(get("/api/v1/search").param("q", "x"), owner, null, null, 200).size()).isZero();
  }

  @Test
  void orderSnapshotsAreNonPiiAndReauthorizeOwner() throws Exception {
    var p = product(10);
    var order =
        call(
            post("/api/v1/orders"),
            owner,
            orderBody(customer, p.path("id").asText(), 2),
            UUID.randomUUID().toString(),
            200);
    String id = order.path("id").asText();
    var projection = call(get(path("order", id)), SERVICE_TOKEN, null, null, 200);
    assertThat(projection.path("text").asText())
        .contains("2 x Original product", "CREATED", "38.50");
    assertThat(projection.toString()).doesNotContain("Synthetic customer", "@example.test");
    assertThat(projection.path("owner_id").asText()).isEqualTo(customer.toString());
    candidates(candidate("order", id, 1), candidate("order", UUID.randomUUID().toString(), 1));
    assertThat(call(get("/api/v1/search").param("q", "pedido"), owner, null, null, 200).size())
        .isEqualTo(1);
    assertThat(call(get("/api/v1/search").param("q", "pedido"), stranger, null, null, 200).size())
        .isZero();
    assertThat(
            call(
                    get("/api/v1/search").param("q", "pedido").param("limit", "1"),
                    admin,
                    null,
                    null,
                    200)
                .size())
        .isEqualTo(1);
    duringRequest.set(
        () -> jdbc.update("UPDATE commerce.users SET is_active=false WHERE id=?", adminUser));
    call(get("/api/v1/search").param("q", "pedido"), admin, null, null, 401);
  }

  @Test
  void browserSearchUsesSameCurrentSourceResults() throws Exception {
    var p = product(4);
    candidates(candidate("product", p.path("id").asText(), 1));
    var session =
        (org.springframework.mock.web.MockHttpSession)
            mvc.perform(
                    post("/login")
                        .with(
                            org.springframework.security.test.web.servlet.request
                                .SecurityMockMvcRequestPostProcessors.csrf())
                        .param("username", adminUser.toString())
                        .param("password", "Synthetic-password-12!"))
                .andExpect(status().is3xxRedirection())
                .andReturn()
                .getRequest()
                .getSession(false);
    mvc.perform(get("/shop/search").session(session).param("q", "product"))
        .andExpect(status().isOk())
        .andExpect(content().string(org.hamcrest.Matchers.containsString("Original product")));
    mvc.perform(get(path("product", p.path("id").asText())).session(session))
        .andExpect(status().isUnauthorized());
  }

  @Test
  void rejectsMalformedOrOversizedUpstreamAndInvalidInputs() throws Exception {
    for (String bad : List.of("", " ", "a".repeat(201)))
      call(get("/api/v1/search").param("q", bad), owner, null, null, 400);
    for (String bad : List.of("0", "21"))
      call(get("/api/v1/search").param("q", "x").param("limit", bad), owner, null, null, 400);
    for (String bad :
        List.of(
            "{",
            "null",
            "{}",
            " ".repeat(65537),
            "[{}]".repeat(21),
            "[" + "{},".repeat(20) + "{}]",
            "[{\"aggregate_type\":\"product\",\"aggregate_id\":\"bad\"}]",
            "[{\"aggregate_type\":\"product\",\"aggregate_id\":\""
                + UUID.randomUUID()
                + "\",\"aggregate_version\":0}]",
            "[{\"aggregate_type\":\"product\",\"aggregate_id\":\""
                + UUID.randomUUID()
                + "\",\"aggregate_version\":1}]")) {
      response.set(bad);
      call(get("/api/v1/search").param("q", "x"), owner, null, null, 503);
    }
    call(get("/api/v1/search").param("q", "x"), null, null, null, 401);
  }
}
