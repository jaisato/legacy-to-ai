package com.jasato.legacy.projection;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.UUID;

public record Projection(
    @JsonProperty("tenant_id") UUID tenantId,
    @JsonProperty("aggregate_type") String aggregateType,
    @JsonProperty("aggregate_id") UUID aggregateId,
    @JsonProperty("aggregate_version") long aggregateVersion,
    boolean deleted,
    @JsonProperty("owner_id") UUID ownerId,
    String title,
    String text,
    Facts facts) {
  public Projection(
      UUID tenantId,
      String aggregateType,
      UUID aggregateId,
      long aggregateVersion,
      boolean deleted,
      UUID ownerId,
      String title,
      String text) {
    this(
        tenantId,
        aggregateType,
        aggregateId,
        aggregateVersion,
        deleted,
        ownerId,
        title,
        text,
        null);
  }

  public record Facts(int revision, Product product, Order order) {}

  public record Product(
      String name, String description, String sku, java.math.BigDecimal price, int stock) {}

  public record Order(String status, java.math.BigDecimal total, java.util.List<Line> lines) {}

  public record Line(UUID productId, String name, java.math.BigDecimal unitPrice, int quantity) {}
}
