package com.jasato.legacy.projection;

import java.util.*;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/internal/v1/inventory")
public class InventoryController {
  private final InventoryService service;

  public InventoryController(InventoryService service) {
    this.service = service;
  }

  @PutMapping("/{id}")
  Map<String, Object> create(@PathVariable UUID id) {
    return service.create(id);
  }

  @GetMapping("/{id}")
  Map<String, Object> page(
      @PathVariable UUID id,
      @RequestParam(defaultValue = "0") long after,
      @RequestParam(defaultValue = "100") int limit) {
    return service.page(id, after, limit);
  }
}
