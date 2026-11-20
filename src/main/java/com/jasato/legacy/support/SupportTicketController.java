package com.jasato.legacy.support;

import jakarta.validation.Valid;
import java.security.Principal;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/internal/v1/support-tickets")
public class SupportTicketController {
  private final SupportTickets tickets;

  public SupportTicketController(SupportTickets tickets) {
    this.tickets = tickets;
  }

  @PostMapping
  ResponseEntity<Map<String, Object>> open(
      Principal principal,
      @RequestHeader("Idempotency-Key") String key,
      @Valid @RequestBody SupportTicketRequest body) {
    var opened = tickets.open(principal.getName(), key, body);
    return ResponseEntity.status(opened.created() ? 201 : 200).body(opened.ticket());
  }

  // Lets a caller recover the reference after a lost response.
  @GetMapping
  Map<String, Object> find(
      @RequestParam("tenant_id") UUID tenant, @RequestParam("external_ref") String externalRef) {
    return tickets.find(tenant, externalRef);
  }

  @GetMapping("/{id}")
  Map<String, Object> get(@PathVariable UUID id) {
    return tickets.get(id);
  }
}
