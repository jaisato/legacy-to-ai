package com.jasato.legacy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jasato.legacy.security.TokenService;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@SpringBootTest
@AutoConfigureMockMvc
abstract class CommerceTestSupport extends DatabaseTestSupport {
  @Autowired MockMvc mvc;
  @Autowired JdbcTemplate jdbc;
  @Autowired ObjectMapper mapper;
  @Autowired TokenService tokens;
  @Autowired PasswordEncoder passwords;

  static String fixturePasswordHash;

  UUID tenant;
  UUID customer;
  UUID otherCustomer;
  UUID adminUser;
  String admin;
  String operator;
  String owner;
  String stranger;
  String otherTenant;

  @BeforeEach
  void fixtures() {
    if (fixturePasswordHash == null)
      fixturePasswordHash = passwords.encode("Synthetic-password-12!");
    tenant = UUID.randomUUID();
    var foreignTenant = UUID.randomUUID();
    jdbc.update(
        "INSERT INTO commerce.tenants(id,name) VALUES (?,?),(?,?)",
        tenant,
        "Synthetic shop",
        foreignTenant,
        "Other shop");
    customer = insertCustomer(tenant);
    otherCustomer = insertCustomer(tenant);
    adminUser = UUID.randomUUID();
    admin = identity(adminUser, tenant, "ADMIN", null);
    operator = identity(UUID.randomUUID(), tenant, "OPERATOR", null);
    owner = identity(UUID.randomUUID(), tenant, "CUSTOMER", customer);
    stranger = identity(UUID.randomUUID(), tenant, "CUSTOMER", otherCustomer);
    otherTenant = identity(UUID.randomUUID(), foreignTenant, "ADMIN", null);
  }

  UUID insertCustomer(UUID tenantId) {
    var id = UUID.randomUUID();
    jdbc.update(
        "INSERT INTO commerce.customers(id,tenant_id,name,email,version) VALUES (?,?,?,?,1)",
        id,
        tenantId,
        "Synthetic customer",
        id + "@example.test");
    return id;
  }

  String identity(UUID id, UUID tenantId, String role, UUID customerId) {
    jdbc.update(
        "INSERT INTO commerce.users(id,tenant_id,username,password_hash,role,customer_id) VALUES (?,?,?,?,?,?)",
        id,
        tenantId,
        id.toString(),
        fixturePasswordHash,
        role,
        customerId);
    return tokens.issue(id, Duration.ofHours(1));
  }

  JsonNode call(
      MockHttpServletRequestBuilder request, String token, Object body, String key, int expected)
      throws Exception {
    if (token != null) request.header("Authorization", "Bearer " + token);
    if (key != null) request.header("Idempotency-Key", key);
    if (body != null)
      request.contentType(MediaType.APPLICATION_JSON).content(mapper.writeValueAsBytes(body));
    var response = mvc.perform(request).andReturn().getResponse();
    assertThat(response.getStatus())
        .as("%s %s", request, response.getContentAsString())
        .isEqualTo(expected);
    return response.getContentAsByteArray().length == 0
        ? mapper.nullNode()
        : mapper.readTree(response.getContentAsByteArray());
  }

  JsonNode product(int stock) throws Exception {
    return call(
        post("/api/v1/products"), admin, productBody(stock), UUID.randomUUID().toString(), 200);
  }

  Map<String, Object> productBody(int stock) {
    return Map.of(
        "sku",
        UUID.randomUUID().toString(),
        "name",
        "Original product",
        "description",
        "Synthetic catalog entry",
        "price",
        new BigDecimal("19.25"),
        "stock",
        stock);
  }

  Map<String, Object> orderBody(UUID customerId, String productId, int quantity) {
    return Map.of(
        "customerId",
        customerId,
        "lines",
        List.of(Map.of("productId", productId, "quantity", quantity)));
  }

  int eventCount() {
    return jdbc.queryForObject(
        "SELECT count(*) FROM commerce.outbox WHERE payload->>'tenant_id'=?",
        Integer.class,
        tenant.toString());
  }
}
