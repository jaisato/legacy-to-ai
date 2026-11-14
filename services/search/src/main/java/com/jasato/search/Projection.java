package com.jasato.search;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.UUID;

public record Projection(
    @JsonProperty("tenant_id") UUID tenantId,
    @JsonProperty("aggregate_type") String type,
    @JsonProperty("aggregate_id") UUID id,
    @JsonProperty("aggregate_version") long version,
    boolean deleted,
    @JsonProperty("owner_id") UUID ownerId,
    String title,
    String text,
    Facts facts) {
  public Projection(
      UUID tenantId,
      String type,
      UUID id,
      long version,
      boolean deleted,
      UUID ownerId,
      String title,
      String text) {
    this(tenantId, type, id, version, deleted, ownerId, title, text, null);
  }

  public record Facts(Integer revision, Product product, Order order) {}

  public record Product(
      String name, String description, String sku, java.math.BigDecimal price, Integer stock) {}

  public record Order(String status, java.math.BigDecimal total, java.util.List<Line> lines) {}

  public record Line(
      UUID productId, String name, java.math.BigDecimal unitPrice, Integer quantity) {}
}
