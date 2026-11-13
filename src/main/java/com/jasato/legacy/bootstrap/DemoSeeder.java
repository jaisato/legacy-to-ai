package com.jasato.legacy.bootstrap;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jasato.legacy.domain.*;
import com.jasato.legacy.security.*;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.*;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
@Profile("seed")
public class DemoSeeder implements ApplicationRunner {
  private final JdbcTemplate jdbc;
  private final PasswordEncoder passwords;
  private final TokenService tokens;
  private final CatalogService commerce;
  private final TransactionTemplate transactions;
  private final ObjectMapper json;
  private final ConfigurableApplicationContext context;
  private final Path output;

  public DemoSeeder(
      JdbcTemplate jdbc,
      PasswordEncoder passwords,
      TokenService tokens,
      CatalogService commerce,
      TransactionTemplate transactions,
      ObjectMapper json,
      ConfigurableApplicationContext context,
      @Value("${demo.credentials-file:/credentials/demo.json}") String output) {
    this.jdbc = jdbc;
    this.passwords = passwords;
    this.tokens = tokens;
    this.commerce = commerce;
    this.transactions = transactions;
    this.json = json;
    this.context = context;
    this.output = Path.of(output);
  }

  static UUID id(String name) {
    return UUID.nameUUIDFromBytes(("legacy-to-ai-demo:" + name).getBytes(StandardCharsets.UTF_8));
  }

  private static String secret() {
    var bytes = new byte[24];
    new SecureRandom().nextBytes(bytes);
    return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
  }

  private void renewTokens() throws Exception {
    var document = json.readTree(output.toFile());
    var accounts = document.path("accounts");
    if (!accounts.isObject() || accounts.isEmpty())
      throw new IllegalStateException("Invalid credential document");
    transactions.executeWithoutResult(
        status ->
            accounts.forEach(
                account ->
                    ((com.fasterxml.jackson.databind.node.ObjectNode) account)
                        .put(
                            "token",
                            tokens.issue(
                                UUID.fromString(account.path("userId").asText()),
                                Duration.ofHours(1)))));
    Path temporary = output.resolveSibling(output.getFileName() + ".new");
    Files.createFile(
        temporary,
        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
    try {
      json.writerWithDefaultPrettyPrinter().writeValue(temporary.toFile(), document);
      Files.move(
          temporary, output, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } finally {
      Files.deleteIfExists(temporary);
    }
  }

  @Override
  public void run(ApplicationArguments args) throws Exception {
    try {
      if (Files.exists(output, LinkOption.NOFOLLOW_LINKS)) {
        if (Files.isSymbolicLink(output))
          throw new IllegalStateException("Credentials must be a regular private file");
        if (args.containsOption("renew-tokens")) renewTokens();
        System.out.println("Existing demo identities preserved: " + output);
        return;
      }
      Files.createFile(
          output,
          PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
      try {
        transactions.executeWithoutResult(
            status -> {
              if (jdbc.queryForObject(
                      "SELECT count(*) FROM commerce.tenants WHERE id IN (?,?)",
                      Integer.class,
                      id("a"),
                      id("b"))
                  != 0)
                throw new IllegalStateException(
                    "Demo identities already exist; restore their private credentials file instead of reseeding");
              var accounts = new LinkedHashMap<String, Object>();
              for (String tenantName : List.of("a", "b")) {
                UUID tenant = id(tenantName);
                jdbc.update(
                    "INSERT INTO commerce.tenants(id,name) VALUES(?,?)",
                    tenant,
                    "Tienda demo " + tenantName.toUpperCase());
                UUID adminId = id(tenantName + ":admin");
                String adminPassword = secret();
                jdbc.update(
                    "INSERT INTO commerce.users(id,tenant_id,username,password_hash,role) VALUES(?,?,?,?,'ADMIN')",
                    adminId,
                    tenant,
                    tenantName + ".admin",
                    passwords.encode(adminPassword));
                var admin = new Actor(adminId, tenant, "ADMIN", null, tenantName + ".admin", "");
                var customer =
                    commerce.createCustomer(
                        admin,
                        "seed-customer",
                        new Requests.Customer(
                            "Cliente demo " + tenantName, tenantName + ".cliente@example.test"));
                UUID customerId = (UUID) customer.get("id");
                for (String role : List.of("operator", "customer")) {
                  UUID user = id(tenantName + ":" + role);
                  String password = secret();
                  jdbc.update(
                      "INSERT INTO commerce.users(id,tenant_id,username,password_hash,role,customer_id) VALUES(?,?,?,?,?,?)",
                      user,
                      tenant,
                      tenantName + "." + role,
                      passwords.encode(password),
                      role.toUpperCase(),
                      role.equals("customer") ? customerId : null);
                  accounts.put(
                      tenantName + "." + role,
                      Map.of(
                          "username",
                          tenantName + "." + role,
                          "password",
                          password,
                          "token",
                          tokens.issue(user, Duration.ofHours(1)),
                          "tenantId",
                          tenant,
                          "userId",
                          user));
                }
                accounts.put(
                    tenantName + ".admin",
                    Map.of(
                        "username",
                        tenantName + ".admin",
                        "password",
                        adminPassword,
                        "token",
                        tokens.issue(adminId, Duration.ofHours(1)),
                        "tenantId",
                        tenant,
                        "userId",
                        adminId));
                commerce.createProduct(
                    admin,
                    "seed-product",
                    new Requests.Product(
                        "DEMO-001",
                        "Mochila urbana",
                        "Mochila impermeable para portátil de 15 pulgadas",
                        new BigDecimal("49.90"),
                        25));
              }
              try {
                json.writerWithDefaultPrettyPrinter()
                    .writeValue(
                        output.toFile(), Map.of("accounts", accounts, "tokenLifetimeHours", 1));
              } catch (java.io.IOException failure) {
                throw new IllegalStateException("Cannot write private demo credentials", failure);
              }
            });
      } catch (Exception failure) {
        Files.deleteIfExists(output);
        throw failure;
      }
      System.out.println("Created demo accounts. Private credentials: " + output);
    } finally {
      context.close();
    }
  }
}
