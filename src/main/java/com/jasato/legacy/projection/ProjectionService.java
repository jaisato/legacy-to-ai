package com.jasato.legacy.projection;

import com.jasato.legacy.domain.DomainException;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Transactional(readOnly = true)
public class ProjectionService {
  private final JdbcTemplate jdbc;

  public ProjectionService(JdbcTemplate jdbc) {
    this.jdbc = jdbc;
  }

  public Projection get(UUID tenant, String type, UUID id) {
    String table =
        switch (type) {
          case "product" -> "products";
          case "order" -> "orders";
          case "customer" -> "customers";
          default -> throw new DomainException(400, "Unknown aggregate type");
        };
    // Table names come solely from the closed switch; values remain bound parameters.
    String columns = type.equals("customer") ? "version" : "*";
    var rows =
        jdbc.queryForList(
            "SELECT " + columns + " FROM commerce." + table + " WHERE tenant_id=? AND id=?",
            tenant,
            id);
    if (rows.isEmpty()) throw new DomainException(404, "Resource not found");
    var row = rows.getFirst();
    long version = ((Number) row.get("version")).longValue();
    if (type.equals("customer") || Boolean.TRUE.equals(row.get("deleted")))
      return new Projection(tenant, type, id, version, true, null, "", "");
    if (type.equals("product")) {
      String title = (String) row.get("name");
      return new Projection(
          tenant,
          type,
          id,
          version,
          false,
          null,
          title,
          title
              + "\n"
              + row.get("description")
              + "\nSKU: "
              + row.get("sku")
              + "\nPrecio EUR: "
              + row.get("price")
              + "\nStock: "
              + row.get("stock"),
          new Projection.Facts(
              1,
              new Projection.Product(
                  title,
                  (String) row.get("description"),
                  (String) row.get("sku"),
                  (java.math.BigDecimal) row.get("price"),
                  ((Number) row.get("stock")).intValue()),
              null));
    }
    var lines =
        jdbc.queryForList(
            "SELECT product_id,product_name,unit_price,quantity FROM commerce.order_lines WHERE order_id=? ORDER BY product_id",
            id);
    StringBuilder text =
        new StringBuilder("Estado: ")
            .append(row.get("status"))
            .append("\nTotal EUR: ")
            .append(row.get("total"));
    for (var line : lines)
      text.append("\n")
          .append(line.get("quantity"))
          .append(" x ")
          .append(line.get("product_name"))
          .append(" (EUR ")
          .append(line.get("unit_price"))
          .append(")");
    return new Projection(
        tenant,
        type,
        id,
        version,
        false,
        (UUID) row.get("customer_id"),
        "Pedido " + id,
        text.toString(),
        new Projection.Facts(
            1,
            null,
            new Projection.Order(
                (String) row.get("status"),
                (java.math.BigDecimal) row.get("total"),
                lines.stream()
                    .map(
                        line ->
                            new Projection.Line(
                                (UUID) line.get("product_id"),
                                (String) line.get("product_name"),
                                (java.math.BigDecimal) line.get("unit_price"),
                                ((Number) line.get("quantity")).intValue()))
                    .toList())));
  }
}
