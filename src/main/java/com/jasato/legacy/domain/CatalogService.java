package com.jasato.legacy.domain;

import com.jasato.legacy.security.Actor;
import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Transactional
public class CatalogService {
  private static final String CUSTOMER = "id,tenant_id AS \"tenantId\",name,email,version,deleted";
  private static final String PRODUCT =
      "id,tenant_id AS \"tenantId\",sku,name,description,price,stock,version,deleted";
  private final JdbcTemplate jdbc;
  private final EventWriter events;
  private final Idempotency idempotency;

  public CatalogService(JdbcTemplate jdbc, EventWriter events, Idempotency idempotency) {
    this.jdbc = jdbc;
    this.events = events;
    this.idempotency = idempotency;
  }

  public static void staff(Actor actor) {
    if (!Set.of("ADMIN", "OPERATOR").contains(actor.role()))
      throw new DomainException(403, "Staff role required");
  }

  static void page(int limit, int offset) {
    if (limit < 1 || limit > 200 || offset < 0 || offset > 1000000)
      throw new DomainException(400, "Invalid pagination");
  }

  static void version(Map<String, Object> row, long expected) {
    if (((Number) row.get("version")).longValue() != expected)
      throw new DomainException(409, "Version conflict");
  }

  Map<String, Object> one(String sql, Object... args) {
    var rows = jdbc.queryForList(sql, args);
    if (rows.isEmpty()) throw new DomainException(404, "Resource not found");
    return rows.getFirst();
  }

  Map<String, Object> customerRow(Actor actor, UUID id, boolean lock) {
    return one(
        "SELECT "
            + CUSTOMER
            + " FROM commerce.customers WHERE tenant_id=? AND id=? AND NOT deleted"
            + (lock ? " FOR UPDATE" : ""),
        actor.tenantId(),
        id);
  }

  Map<String, Object> productRow(Actor actor, UUID id, boolean lock) {
    return one(
        "SELECT "
            + PRODUCT
            + " FROM commerce.products WHERE tenant_id=? AND id=? AND NOT deleted"
            + (lock ? " FOR UPDATE" : ""),
        actor.tenantId(),
        id);
  }

  public List<Map<String, Object>> customers(Actor actor, int limit, int offset) {
    staff(actor);
    page(limit, offset);
    return jdbc.queryForList(
        "SELECT "
            + CUSTOMER
            + " FROM commerce.customers WHERE tenant_id=? AND NOT deleted ORDER BY id LIMIT ? OFFSET ?",
        actor.tenantId(),
        limit,
        offset);
  }

  public Map<String, Object> customer(Actor actor, UUID id) {
    var row = customerRow(actor, id, false);
    if (actor.role().equals("CUSTOMER") && !id.equals(actor.customerId()))
      throw new DomainException(404, "Resource not found");
    return row;
  }

  public Map<String, Object> createCustomer(Actor actor, String key, Requests.Customer request) {
    staff(actor);
    return idempotency.execute(
        actor,
        "POST /customers",
        key,
        request,
        () -> {
          UUID id = UUID.randomUUID();
          jdbc.update(
              "INSERT INTO commerce.customers(id,tenant_id,name,email,version) VALUES(?,?,?,?,1)",
              id,
              actor.tenantId(),
              request.name(),
              request.email());
          events.changed(actor.tenantId(), "customer", id, 1, "customer.created");
          return customerRow(actor, id, false);
        });
  }

  public Map<String, Object> updateCustomer(
      Actor actor, UUID id, String key, Requests.CustomerUpdate request) {
    staff(actor);
    return idempotency.execute(
        actor,
        "PUT /customers/" + id,
        key,
        request,
        () -> {
          version(customerRow(actor, id, true), request.version());
          jdbc.update(
              "UPDATE commerce.customers SET name=?,email=?,version=version+1 WHERE tenant_id=? AND id=?",
              request.name(),
              request.email(),
              actor.tenantId(),
              id);
          events.changed(
              actor.tenantId(), "customer", id, request.version() + 1, "customer.updated");
          return customerRow(actor, id, false);
        });
  }

  public Map<String, Object> deleteCustomer(Actor actor, UUID id, String key, long expected) {
    staff(actor);
    return idempotency.execute(
        actor,
        "DELETE /customers/" + id,
        key,
        expected,
        () -> {
          version(customerRow(actor, id, true), expected);
          jdbc.update(
              "UPDATE commerce.customers SET name='Deleted customer',email='',deleted=true,version=version+1 WHERE tenant_id=? AND id=?",
              actor.tenantId(),
              id);
          jdbc.update(
              "UPDATE commerce.users SET is_active=false WHERE tenant_id=? AND customer_id=?",
              actor.tenantId(),
              id);
          events.changed(actor.tenantId(), "customer", id, expected + 1, "customer.deleted");
          return Map.of("id", id, "version", expected + 1, "deleted", true);
        });
  }

  public List<Map<String, Object>> products(Actor actor, int limit, int offset) {
    page(limit, offset);
    return jdbc.queryForList(
        "SELECT "
            + PRODUCT
            + " FROM commerce.products WHERE tenant_id=? AND NOT deleted ORDER BY id LIMIT ? OFFSET ?",
        actor.tenantId(),
        limit,
        offset);
  }

  public Map<String, Object> product(Actor actor, UUID id) {
    return productRow(actor, id, false);
  }

  public Map<String, Object> createProduct(Actor actor, String key, Requests.Product request) {
    staff(actor);
    return idempotency.execute(
        actor,
        "POST /products",
        key,
        request,
        () -> {
          UUID id = UUID.randomUUID();
          jdbc.update(
              "INSERT INTO commerce.products(id,tenant_id,sku,name,description,price,stock,version) VALUES(?,?,?,?,?,?,?,1)",
              id,
              actor.tenantId(),
              request.sku(),
              request.name(),
              request.description(),
              request.price(),
              request.stock());
          events.changed(actor.tenantId(), "product", id, 1, "product.created");
          return productRow(actor, id, false);
        });
  }

  public Map<String, Object> updateProduct(
      Actor actor, UUID id, String key, Requests.ProductUpdate request) {
    staff(actor);
    return idempotency.execute(
        actor,
        "PUT /products/" + id,
        key,
        request,
        () -> {
          version(productRow(actor, id, true), request.version());
          jdbc.update(
              "UPDATE commerce.products SET sku=?,name=?,description=?,price=?,stock=?,version=version+1 WHERE tenant_id=? AND id=?",
              request.sku(),
              request.name(),
              request.description(),
              request.price(),
              request.stock(),
              actor.tenantId(),
              id);
          events.changed(actor.tenantId(), "product", id, request.version() + 1, "product.updated");
          return productRow(actor, id, false);
        });
  }

  public Map<String, Object> deleteProduct(Actor actor, UUID id, String key, long expected) {
    staff(actor);
    return idempotency.execute(
        actor,
        "DELETE /products/" + id,
        key,
        expected,
        () -> {
          version(productRow(actor, id, true), expected);
          jdbc.update(
              "UPDATE commerce.products SET deleted=true,version=version+1 WHERE tenant_id=? AND id=?",
              actor.tenantId(),
              id);
          events.changed(actor.tenantId(), "product", id, expected + 1, "product.deleted");
          return Map.of("id", id, "version", expected + 1, "deleted", true);
        });
  }
}
