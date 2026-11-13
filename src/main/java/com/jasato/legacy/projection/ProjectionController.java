package com.jasato.legacy.projection;

import java.util.UUID;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/internal/v1/projections")
public class ProjectionController {
  private final ProjectionService projections;

  public ProjectionController(ProjectionService projections) {
    this.projections = projections;
  }

  @GetMapping("/{tenant}/{type}/{id}")
  Projection get(@PathVariable UUID tenant, @PathVariable String type, @PathVariable UUID id) {
    return projections.get(tenant, type, id);
  }
}
