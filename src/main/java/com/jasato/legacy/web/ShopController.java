package com.jasato.legacy.web;

import com.jasato.legacy.domain.*;
import com.jasato.legacy.security.Actor;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.util.*;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

@Controller
@RequestMapping("/shop")
@Validated
public class ShopController {
  private final CatalogService service;
  private final OrderService orders;

  public ShopController(CatalogService service, OrderService orders) {
    this.service = service;
    this.orders = orders;
  }

  @GetMapping
  String shop(@AuthenticationPrincipal Actor actor, Model model) {
    model.addAttribute("actor", actor);
    model.addAttribute("staff", !actor.role().equals("CUSTOMER"));
    model.addAttribute("products", service.products(actor, 100, 0));
    model.addAttribute("orders", orders.orders(actor, 100, 0));
    model.addAttribute(
        "customers",
        actor.role().equals("CUSTOMER")
            ? List.of(service.customer(actor, actor.customerId()))
            : service.customers(actor, 100, 0));
    model.addAttribute("requestKey", UUID.randomUUID().toString());
    return "shop";
  }

  @PostMapping("/products")
  String product(
      @AuthenticationPrincipal Actor actor,
      @RequestParam String key,
      @Valid @ModelAttribute Requests.Product product) {
    service.createProduct(actor, key, product);
    return "redirect:/shop";
  }

  @PostMapping("/customers")
  String customer(
      @AuthenticationPrincipal Actor actor,
      @RequestParam String key,
      @Valid @ModelAttribute Requests.Customer customer) {
    service.createCustomer(actor, key, customer);
    return "redirect:/shop";
  }

  @PostMapping("/orders")
  String order(
      @AuthenticationPrincipal Actor actor,
      @RequestParam String key,
      @RequestParam UUID customerId,
      @RequestParam UUID productId,
      @RequestParam @Min(1) @Max(10000) int quantity) {
    orders.createOrder(
        actor,
        key,
        new Requests.Order(customerId, List.of(new Requests.Line(productId, quantity))));
    return "redirect:/shop";
  }

  @PostMapping("/orders/{id}/status")
  String status(
      @AuthenticationPrincipal Actor actor,
      @PathVariable UUID id,
      @RequestParam String key,
      @Valid @ModelAttribute Requests.Status status) {
    orders.updateStatus(actor, id, key, status);
    return "redirect:/shop";
  }
}
