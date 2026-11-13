package com.jasato.legacy.web;

import com.jasato.legacy.domain.*;
import com.jasato.legacy.security.Actor;
import jakarta.validation.Valid;
import java.util.*;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1")
@Validated
public class OrderController {
  private final OrderService service;

  public OrderController(OrderService service) {
    this.service = service;
  }

  @GetMapping("/orders")
  public Object orders(
      @AuthenticationPrincipal Actor actor,
      @RequestParam(defaultValue = "50") int limit,
      @RequestParam(defaultValue = "0") int offset) {
    return service.orders(actor, limit, offset);
  }

  @GetMapping("/orders/{id}")
  public Object order(@AuthenticationPrincipal Actor actor, @PathVariable UUID id) {
    return service.order(actor, id);
  }

  @PostMapping("/orders")
  public Object createOrder(
      @AuthenticationPrincipal Actor actor,
      @RequestHeader("Idempotency-Key") String key,
      @Valid @RequestBody Requests.Order body) {
    return service.createOrder(actor, key, body);
  }

  @PutMapping("/orders/{id}/status")
  public Object status(
      @AuthenticationPrincipal Actor actor,
      @PathVariable UUID id,
      @RequestHeader("Idempotency-Key") String key,
      @Valid @RequestBody Requests.Status body) {
    return service.updateStatus(actor, id, key, body);
  }
}
