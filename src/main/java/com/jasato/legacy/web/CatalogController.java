package com.jasato.legacy.web;

import com.jasato.legacy.domain.*;
import com.jasato.legacy.security.Actor;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Positive;
import java.util.*;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1")
@Validated
public class CatalogController {
  private final CatalogService service;

  public CatalogController(CatalogService service) {
    this.service = service;
  }

  @GetMapping("/customers")
  public Object customers(
      @AuthenticationPrincipal Actor actor,
      @RequestParam(defaultValue = "50") int limit,
      @RequestParam(defaultValue = "0") int offset) {
    return service.customers(actor, limit, offset);
  }

  @GetMapping("/customers/{id}")
  public Object customer(@AuthenticationPrincipal Actor actor, @PathVariable UUID id) {
    return service.customer(actor, id);
  }

  @PostMapping("/customers")
  public Object createCustomer(
      @AuthenticationPrincipal Actor actor,
      @RequestHeader("Idempotency-Key") String key,
      @Valid @RequestBody Requests.Customer body) {
    return service.createCustomer(actor, key, body);
  }

  @PutMapping("/customers/{id}")
  public Object updateCustomer(
      @AuthenticationPrincipal Actor actor,
      @PathVariable UUID id,
      @RequestHeader("Idempotency-Key") String key,
      @Valid @RequestBody Requests.CustomerUpdate body) {
    return service.updateCustomer(actor, id, key, body);
  }

  @DeleteMapping("/customers/{id}")
  public Object deleteCustomer(
      @AuthenticationPrincipal Actor actor,
      @PathVariable UUID id,
      @RequestHeader("Idempotency-Key") String key,
      @RequestParam @Positive long version) {
    return service.deleteCustomer(actor, id, key, version);
  }

  @GetMapping("/products")
  public Object products(
      @AuthenticationPrincipal Actor actor,
      @RequestParam(defaultValue = "50") int limit,
      @RequestParam(defaultValue = "0") int offset) {
    return service.products(actor, limit, offset);
  }

  @GetMapping("/products/{id}")
  public Object product(@AuthenticationPrincipal Actor actor, @PathVariable UUID id) {
    return service.product(actor, id);
  }

  @PostMapping("/products")
  public Object createProduct(
      @AuthenticationPrincipal Actor actor,
      @RequestHeader("Idempotency-Key") String key,
      @Valid @RequestBody Requests.Product body) {
    return service.createProduct(actor, key, body);
  }

  @PutMapping("/products/{id}")
  public Object updateProduct(
      @AuthenticationPrincipal Actor actor,
      @PathVariable UUID id,
      @RequestHeader("Idempotency-Key") String key,
      @Valid @RequestBody Requests.ProductUpdate body) {
    return service.updateProduct(actor, id, key, body);
  }

  @DeleteMapping("/products/{id}")
  public Object deleteProduct(
      @AuthenticationPrincipal Actor actor,
      @PathVariable UUID id,
      @RequestHeader("Idempotency-Key") String key,
      @RequestParam @Positive long version) {
    return service.deleteProduct(actor, id, key, version);
  }
}
