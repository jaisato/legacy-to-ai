package com.jasato.legacy.assistant;

import com.fasterxml.jackson.databind.JsonNode;
import com.jasato.legacy.domain.*;
import com.jasato.legacy.projection.SourceSearchService;
import com.jasato.legacy.security.*;
import java.util.*;
import org.springframework.stereotype.Service;

/** Deliberately contains no mutation capabilities or administrator credentials. */
@Service
public class ReadTools {
  private final ToolBudget budget = new ToolBudget(java.time.Clock.systemUTC());
  private final CatalogService catalog;
  private final OrderService orders;
  private final SourceSearchService search;
  private final IdentityService identities;

  public ReadTools(
      CatalogService catalog,
      OrderService orders,
      SourceSearchService search,
      IdentityService identities) {
    this.catalog = catalog;
    this.orders = orders;
    this.search = search;
    this.identities = identities;
  }

  public Object call(Actor original, String name, JsonNode args) {
    Actor actor =
        identities
            .findActive(original.id())
            .orElseThrow(() -> new DomainException(401, "Invalid credentials"));
    budget.admit(actor.id());
    Set<String> allowed =
        switch (name) {
          case "get_product", "get_order" -> Set.of("id");
          case "search_products" -> Set.of("query");
          case "list_my_orders" -> Set.of();
          default -> throw new IllegalArgumentException("Unknown tool");
        };
    if (!args.isObject()) throw new IllegalArgumentException("Arguments must be an object");
    args.fieldNames()
        .forEachRemaining(
            key -> {
              if (!allowed.contains(key)) throw new IllegalArgumentException("Unknown argument");
            });
    return switch (name) {
      case "get_product" -> catalog.product(actor, UUID.fromString(text(args, "id")));
      case "get_order" -> orders.order(actor, UUID.fromString(text(args, "id")));
      case "search_products" ->
          search.search(actor, text(args, "query"), 20).stream()
              .filter(hit -> hit.source().aggregateType().equals("product"))
              .toList();
      default -> {
        if (!actor.role().equals("CUSTOMER"))
          throw new DomainException(403, "A customer identity is required for my orders");
        yield orders.orders(actor, 20, 0);
      }
    };
  }

  private static String text(JsonNode args, String key) {
    JsonNode value = args.path(key);
    if (!value.isTextual() || value.asText().isBlank() || value.asText().length() > 200)
      throw new IllegalArgumentException("Invalid argument");
    return value.asText();
  }

  public List<Map<String, Object>> definitions() {
    return List.of(
        definition(
            "search_products", "Search visible products using current source evidence", "query"),
        definition("get_product", "Read a visible product by UUID", "id"),
        definition("get_order", "Read an authorized order by UUID", "id"),
        definition(
            "list_my_orders",
            "Read the first 20 orders belonging to the authenticated customer",
            null));
  }

  private static Map<String, Object> definition(String name, String description, String argument) {
    return Map.of(
        "name",
        name,
        "description",
        description,
        "inputSchema",
        Map.of(
            "type",
            "object",
            "properties",
            argument == null
                ? Map.of()
                : Map.of(argument, Map.of("type", "string", "minLength", 1, "maxLength", 200)),
            "required",
            argument == null ? List.of() : List.of(argument),
            "additionalProperties",
            false),
        "annotations",
        Map.of(
            "readOnlyHint",
            true,
            "destructiveHint",
            false,
            "idempotentHint",
            true,
            "openWorldHint",
            false));
  }
}
