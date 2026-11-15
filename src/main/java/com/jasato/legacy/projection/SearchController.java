package com.jasato.legacy.projection;

import com.jasato.legacy.security.Actor;
import java.util.List;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.*;

@Controller
public class SearchController {
  private final SourceSearchService search;

  public SearchController(SourceSearchService search) {
    this.search = search;
  }

  @GetMapping("/api/v1/search")
  @ResponseBody
  public List<SourceSearchService.Hit> api(
      @AuthenticationPrincipal Actor actor,
      @RequestParam String q,
      @RequestParam(defaultValue = "10") int limit) {
    return search.search(actor, q, limit);
  }

  @GetMapping("/api/v1/synchronization/{type}/{id}")
  @ResponseBody
  public org.springframework.http.ResponseEntity<SourceSearchService.Synchronization>
      synchronization(
          @AuthenticationPrincipal Actor actor,
          @PathVariable String type,
          @PathVariable java.util.UUID id) {
    return org.springframework.http.ResponseEntity.ok()
        .cacheControl(org.springframework.http.CacheControl.noStore())
        .body(search.synchronization(actor, type, id));
  }

  @GetMapping("/shop/search")
  public String shop(@AuthenticationPrincipal Actor actor, @RequestParam String q, Model model) {
    model.addAttribute("query", q);
    model.addAttribute("results", search.search(actor, q, 10));
    return "search";
  }
}
