package com.jasato.legacy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jasato.legacy.bootstrap.DemoSeeder;
import com.jasato.legacy.domain.CatalogService;
import com.jasato.legacy.security.TokenService;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.DefaultApplicationArguments;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.web.MockHttpSession;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest
@AutoConfigureMockMvc
class SeedAndShopTest extends DatabaseTestSupport {
  @Autowired MockMvc mvc;
  @Autowired JdbcTemplate jdbc;
  @Autowired PasswordEncoder passwords;
  @Autowired TokenService tokens;
  @Autowired CatalogService commerce;
  @Autowired TransactionTemplate transactions;
  @Autowired ObjectMapper mapper;
  @TempDir Path temporary;

  DemoSeeder seeder(Path path) {
    return new DemoSeeder(
        jdbc,
        passwords,
        tokens,
        commerce,
        transactions,
        mapper,
        mock(ConfigurableApplicationContext.class),
        path.toString());
  }

  @Test
  void seedIsPrivateRepeatableAndNeverSilentlyReplacesExistingIdentities() throws Exception {
    Path credentials = temporary.resolve("demo.json");
    var args = new DefaultApplicationArguments(new String[0]);
    seeder(credentials).run(args);
    var raw = Files.readString(credentials);
    var document = mapper.readTree(raw);
    assertThat(document.get("accounts").size()).isEqualTo(6);
    assertThat(Files.getPosixFilePermissions(credentials))
        .isEqualTo(PosixFilePermissions.fromString("rw-------"));
    assertThat(raw).doesNotContain("$2a$", "password_hash");
    for (var account : document.get("accounts")) {
      var actor = tokens.authenticate(account.get("token").asText()).orElseThrow();
      assertThat(actor.tenantId().toString()).isEqualTo(account.get("tenantId").asText());
      assertThat(passwords.matches(account.get("password").asText(), actor.password())).isTrue();
    }
    int users = jdbc.queryForObject("SELECT count(*) FROM commerce.users", Integer.class);
    int events = jdbc.queryForObject("SELECT count(*) FROM commerce.outbox", Integer.class);
    seeder(credentials).run(args);
    assertThat(Files.readString(credentials)).isEqualTo(raw);
    assertThat(jdbc.queryForObject("SELECT count(*) FROM commerce.users", Integer.class))
        .isEqualTo(users);
    assertThat(jdbc.queryForObject("SELECT count(*) FROM commerce.outbox", Integer.class))
        .isEqualTo(events);
    seeder(credentials).run(new DefaultApplicationArguments("--renew-tokens"));
    var renewed = mapper.readTree(Files.readString(credentials));
    for (var entries = document.get("accounts").fields(); entries.hasNext(); ) {
      var entry = entries.next();
      var before = entry.getValue();
      var after = renewed.get("accounts").get(entry.getKey());
      assertThat(after.get("userId")).isEqualTo(before.get("userId"));
      assertThat(after.get("password")).isEqualTo(before.get("password"));
      assertThat(after.get("token")).isNotEqualTo(before.get("token"));
      assertThat(tokens.authenticate(after.get("token").asText())).isPresent();
    }
    assertThat(Files.getPosixFilePermissions(credentials))
        .isEqualTo(PosixFilePermissions.fromString("rw-------"));
    assertThat(credentials.resolveSibling("demo.json.new")).doesNotExist();
    assertThat(jdbc.queryForObject("SELECT count(*) FROM commerce.users", Integer.class))
        .isEqualTo(users);
    Path missing = temporary.resolve("different.json");
    assertThatThrownBy(() -> seeder(missing).run(args))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("already exist");
    assertThat(missing).doesNotExist();
    assertThat(jdbc.queryForObject("SELECT count(*) FROM commerce.users", Integer.class))
        .isEqualTo(users);
  }

  @Test
  void browserFormsUseDomainRulesAndRefreshPermissions() throws Exception {
    UUID tenant = UUID.randomUUID();
    UUID admin = UUID.randomUUID();
    String username = admin.toString();
    String hash = passwords.encode("Browser-test-password!");
    jdbc.update("INSERT INTO commerce.tenants(id,name) VALUES (?,?)", tenant, "Browser fixture");
    jdbc.update(
        "INSERT INTO commerce.users(id,tenant_id,username,password_hash,role) VALUES (?,?,?,?,?)",
        admin,
        tenant,
        username,
        hash,
        "ADMIN");
    var login =
        mvc.perform(
                post("/login")
                    .with(csrf())
                    .param("username", username)
                    .param("password", "Browser-test-password!"))
            .andExpect(status().is3xxRedirection())
            .andReturn();
    var session = (MockHttpSession) login.getRequest().getSession(false);
    mvc.perform(
            post("/shop/customers")
                .session(session)
                .with(csrf())
                .param("key", "browser-customer")
                .param("name", "Browser buyer")
                .param("email", "buyer@example.test"))
        .andExpect(status().is3xxRedirection());
    UUID customer =
        jdbc.queryForObject(
            "SELECT id FROM commerce.customers WHERE tenant_id=?", UUID.class, tenant);
    mvc.perform(
            post("/shop/products")
                .session(session)
                .with(csrf())
                .param("key", "browser-product")
                .param("sku", "BROWSER-1")
                .param("name", "Browser product")
                .param("description", "Product from browser")
                .param("price", "10.50")
                .param("stock", "5"))
        .andExpect(status().is3xxRedirection());
    UUID product =
        jdbc.queryForObject(
            "SELECT id FROM commerce.products WHERE tenant_id=?", UUID.class, tenant);
    mvc.perform(
            post("/shop/orders")
                .session(session)
                .with(csrf())
                .param("key", "browser-order")
                .param("customerId", customer.toString())
                .param("productId", product.toString())
                .param("quantity", "2"))
        .andExpect(status().is3xxRedirection());
    UUID order =
        jdbc.queryForObject("SELECT id FROM commerce.orders WHERE tenant_id=?", UUID.class, tenant);
    mvc.perform(
            post("/shop/orders/" + order + "/status")
                .session(session)
                .with(csrf())
                .param("key", "browser-status")
                .param("version", "1")
                .param("status", "CONFIRMED"))
        .andExpect(status().is3xxRedirection());
    assertThat(
            jdbc.queryForObject(
                "SELECT status FROM commerce.orders WHERE id=?", String.class, order))
        .isEqualTo("CONFIRMED");
    var page = mvc.perform(get("/shop").session(session)).andExpect(status().isOk()).andReturn();
    assertThat(page.getResponse().getContentAsString())
        .contains("Browser product", "Browser buyer");
    jdbc.update(
        "UPDATE commerce.users SET role='CUSTOMER',customer_id=? WHERE id=?", customer, admin);
    mvc.perform(get("/shop").session(session)).andExpect(status().isOk());
    mvc.perform(
            post("/shop/products")
                .session(session)
                .with(csrf())
                .param("key", "after-demotion")
                .param("sku", "BROWSER-2")
                .param("name", "Forbidden product")
                .param("description", "No")
                .param("price", "1.00")
                .param("stock", "1"))
        .andExpect(status().isForbidden());
    mvc.perform(
            post("/shop/orders")
                .session(session)
                .param("key", "without-csrf")
                .param("customerId", customer.toString())
                .param("productId", product.toString())
                .param("quantity", "1"))
        .andExpect(status().isForbidden());
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM commerce.orders WHERE tenant_id=?", Integer.class, tenant))
        .isEqualTo(1);
  }

  @Test
  void seedRejectsSymlinksAndMalformedRenewalDocuments() throws Exception {
    var target = temporary.resolve("existing.json");
    Files.writeString(target, "{\"accounts\":{}}");
    var link = temporary.resolve("linked.json");
    Files.createSymbolicLink(link, target);
    assertThatThrownBy(() -> seeder(link).run(new DefaultApplicationArguments("--renew-tokens")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("regular private file");
    assertThatThrownBy(() -> seeder(target).run(new DefaultApplicationArguments("--renew-tokens")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Invalid credential document");
    assertThat(Files.readString(target)).isEqualTo("{\"accounts\":{}}");
  }
}
