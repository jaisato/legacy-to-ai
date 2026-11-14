package com.jasato.legacy.analytics;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.UUID;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/internal/v1/analytics/baselines")
public class AnalyticsController {
  private final AnalyticsBaselines baselines;

  public AnalyticsController(AnalyticsBaselines baselines) {
    this.baselines = baselines;
  }

  @PutMapping("/{id}")
  JsonNode create(@PathVariable UUID id) {
    return baselines.create(id);
  }

  @GetMapping("/{id}")
  JsonNode get(@PathVariable UUID id) {
    return baselines.get(id);
  }
}
