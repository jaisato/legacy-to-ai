package com.jasato.legacy.domain;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

public final class Requests {
  private Requests() {}

  public record Customer(
      @NotBlank @Size(max = 200) String name, @NotBlank @Email @Size(max = 254) String email) {}

  public record CustomerUpdate(
      @Positive long version,
      @NotBlank @Size(max = 200) String name,
      @NotBlank @Email @Size(max = 254) String email) {}

  public record Product(
      @NotBlank @Size(max = 80) String sku,
      @NotBlank @Size(max = 200) String name,
      @NotNull @Size(max = 4000) String description,
      @NotNull @DecimalMin("0.00") @Digits(integer = 12, fraction = 2) BigDecimal price,
      @Min(0) @Max(1000000) int stock) {}

  public record ProductUpdate(
      @Positive long version,
      @NotBlank @Size(max = 80) String sku,
      @NotBlank @Size(max = 200) String name,
      @NotNull @Size(max = 4000) String description,
      @NotNull @DecimalMin("0.00") @Digits(integer = 12, fraction = 2) BigDecimal price,
      @Min(0) @Max(1000000) int stock) {}

  public record Line(@NotNull UUID productId, @Min(1) @Max(10000) int quantity) {}

  public record Order(
      @NotNull UUID customerId, @NotEmpty @Size(max = 100) List<@NotNull @Valid Line> lines) {}

  public record Status(
      @Positive long version,
      @NotBlank @Pattern(regexp = "CREATED|CONFIRMED|SHIPPED|DELIVERED|CANCELLED") String status) {}
}
