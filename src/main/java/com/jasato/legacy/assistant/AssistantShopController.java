package com.jasato.legacy.assistant;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jasato.legacy.domain.DomainException;
import com.jasato.legacy.projection.SourceSearchService;
import com.jasato.legacy.security.Actor;
import java.util.*;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.*;

@Controller
public class AssistantShopController {
  private final AssistantService assistant;
  private final ReadTools tools;
  private final SourceSearchService search;
  private final ObjectMapper mapper;

  public AssistantShopController(
      AssistantService assistant,
      ReadTools tools,
      SourceSearchService search,
      ObjectMapper mapper) {
    this.assistant = assistant;
    this.tools = tools;
    this.search = search;
    this.mapper = mapper;
  }

  @GetMapping("/shop/assistant")
  public String form() {
    return "assistant";
  }

  @PostMapping("/shop/assistant")
  public String answer(
      @AuthenticationPrincipal Actor actor, @RequestParam String question, Model model) {
    model.addAttribute("question", question);
    model.addAttribute("answer", assistant.answer(actor, question));
    return "assistant";
  }

  @GetMapping("/shop/evidence/{type}/{id}")
  public String evidence(
      @AuthenticationPrincipal Actor actor,
      @PathVariable String type,
      @PathVariable UUID id,
      Model model)
      throws Exception {
    if (!Set.of("product", "order").contains(type))
      throw new DomainException(400, "Invalid entity type");
    var data = tools.call(actor, "get_" + type, mapper.valueToTree(Map.of("id", id.toString())));
    model.addAttribute("facts", mapper.valueToTree(data));
    model.addAttribute("id", id);
    model.addAttribute("type", type);
    try {
      model.addAttribute("sync", search.synchronization(actor, type, id));
    } catch (DomainException failure) {
      if (failure.status() != 503) throw failure;
      model.addAttribute("syncUnavailable", true);
    }
    return "evidence";
  }
}
