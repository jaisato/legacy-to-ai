package com.jasato.legacy.domain;

import static com.jasato.legacy.domain.CatalogService.*;

import com.jasato.legacy.security.Actor;
import java.math.BigDecimal;
import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Transactional
public class OrderService {
  private static final String ORDER =
      "id,tenant_id AS \"tenantId\",customer_id AS \"customerId\",status,version,total";
  private final JdbcTemplate jdbc;
  private final EventWriter events;
  private final Idempotency idempotency;
  private final CatalogService catalog;

  public OrderService(
      JdbcTemplate jdbc, EventWriter events, Idempotency idempotency, CatalogService catalog) {
    this.jdbc = jdbc;
    this.events = events;
    this.idempotency = idempotency;
    this.catalog = catalog;
  }

  public List<Map<String, Object>> orders(Actor actor, int limit, int offset) {
    page(limit, offset);
    if (actor.role().equals("CUSTOMER"))
      return jdbc.queryForList(
          "SELECT "
              + ORDER
              + " FROM commerce.orders WHERE tenant_id=? AND customer_id=? ORDER BY id LIMIT ? OFFSET ?",
          actor.tenantId(),
          actor.customerId(),
          limit,
          offset);
    return jdbc.queryForList(
        "SELECT " + ORDER + " FROM commerce.orders WHERE tenant_id=? ORDER BY id LIMIT ? OFFSET ?",
        actor.tenantId(),
        limit,
        offset);
  }

  public Map<String, Object> order(Actor actor, UUID id) {
    var result =
        catalog.one(
            "SELECT " + ORDER + " FROM commerce.orders WHERE tenant_id=? AND id=?",
            actor.tenantId(),
            id);
    if (actor.role().equals("CUSTOMER") && !result.get("customerId").equals(actor.customerId()))
      throw new DomainException(404, "Resource not found");
    result.put(
        "lines",
        jdbc.queryForList(
            "SELECT product_id AS \"productId\",product_name AS \"productName\",unit_price AS \"unitPrice\",quantity FROM commerce.order_lines WHERE order_id=? ORDER BY product_id",
            id));
    return result;
  }

  public Map<String, Object> createOrder(Actor actor, String key, Requests.Order request) {
    if (actor.role().equals("CUSTOMER") && !request.customerId().equals(actor.customerId()))
      throw new DomainException(403, "Cannot create orders for another customer");
    return idempotency.execute(
        actor,
        "POST /orders",
        key,
        request,
        () -> {
          catalog.customerRow(actor, request.customerId(), true);
          var quantities = new TreeMap<UUID, Integer>(Comparator.comparing(UUID::toString));
          for (var line : request.lines()) {
            if (quantities.put(line.productId(), line.quantity()) != null)
              throw new DomainException(400, "Duplicate product line");
          }
          var locked = new LinkedHashMap<UUID, Map<String, Object>>();
          BigDecimal total = BigDecimal.ZERO;
          // A common product lock order prevents deadlocks between multi-line orders.
          for (var entry : quantities.entrySet()) {
            var product = catalog.productRow(actor, entry.getKey(), true);
            if ((int) product.get("stock") < entry.getValue())
              throw new DomainException(409, "Insufficient stock");
            total =
                total.add(
                    ((BigDecimal) product.get("price"))
                        .multiply(BigDecimal.valueOf(entry.getValue())));
            locked.put(entry.getKey(), product);
          }
          if (total.compareTo(new BigDecimal("99999999999999.99")) > 0)
            throw new DomainException(400, "Order total exceeds limit");
          UUID id = UUID.randomUUID();
          jdbc.update(
              "INSERT INTO commerce.orders(id,tenant_id,customer_id,status,version,total) VALUES(?,?,?,'CREATED',1,?)",
              id,
              actor.tenantId(),
              request.customerId(),
              total);
          for (var entry : locked.entrySet()) {
            UUID productId = entry.getKey();
            var product = entry.getValue();
            int quantity = quantities.get(productId);
            jdbc.update(
                "INSERT INTO commerce.order_lines(id,order_id,product_id,product_name,unit_price,quantity) VALUES(?,?,?,?,?,?)",
                UUID.randomUUID(),
                id,
                productId,
                product.get("name"),
                product.get("price"),
                quantity);
            jdbc.update(
                "UPDATE commerce.products SET stock=stock-?,version=version+1 WHERE tenant_id=? AND id=?",
                quantity,
                actor.tenantId(),
                productId);
            events.changed(
                actor.tenantId(),
                "product",
                productId,
                ((Number) product.get("version")).longValue() + 1,
                "product.updated");
          }
          events.changed(actor.tenantId(), "order", id, 1, "order.created");
          return order(actor, id);
        });
  }

  public Map<String, Object> updateStatus(
      Actor actor, UUID id, String key, Requests.Status request) {
    staff(actor);
    return idempotency.execute(
        actor,
        "PUT /orders/" + id + "/status",
        key,
        request,
        () -> {
          var row =
              catalog.one(
                  "SELECT " + ORDER + " FROM commerce.orders WHERE tenant_id=? AND id=? FOR UPDATE",
                  actor.tenantId(),
                  id);
          version(row, request.version());
          String before = (String) row.get("status");
          Set<String> allowed =
              switch (before) {
                case "CREATED" -> Set.of("CONFIRMED", "CANCELLED");
                case "CONFIRMED" -> Set.of("SHIPPED", "CANCELLED");
                case "SHIPPED" -> Set.of("DELIVERED");
                default -> Set.of();
              };
          if (!allowed.contains(request.status()))
            throw new DomainException(409, "Invalid order transition");
          if (request.status().equals("CANCELLED")) {
            var lines =
                jdbc.queryForList(
                    "SELECT product_id,quantity FROM commerce.order_lines WHERE order_id=? ORDER BY product_id",
                    id);
            for (var line : lines) {
              UUID productId = (UUID) line.get("product_id");
              var product =
                  catalog.one(
                      "SELECT version,deleted FROM commerce.products WHERE tenant_id=? AND id=? FOR UPDATE",
                      actor.tenantId(),
                      productId);
              jdbc.update(
                  "UPDATE commerce.products SET stock=stock+?,version=version+1 WHERE tenant_id=? AND id=?",
                  line.get("quantity"),
                  actor.tenantId(),
                  productId);
              events.changed(
                  actor.tenantId(),
                  "product",
                  productId,
                  ((Number) product.get("version")).longValue() + 1,
                  (boolean) product.get("deleted") ? "product.deleted" : "product.updated");
            }
          }
          jdbc.update(
              "UPDATE commerce.orders SET status=?,version=version+1 WHERE tenant_id=? AND id=?",
              request.status(),
              actor.tenantId(),
              id);
          events.changed(actor.tenantId(), "order", id, request.version() + 1, "order.updated");
          return order(actor, id);
        });
  }
}
