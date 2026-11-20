package com.jasato.legacy.assistant;

import com.fasterxml.jackson.databind.*;
import com.jasato.legacy.domain.DomainException;
import com.jasato.legacy.security.Actor;
import java.util.*;
import java.util.concurrent.Semaphore;
import org.springframework.stereotype.Service;

@Service
public class AssistantService {
  public record Evidence(String type, String id, long version, String reference, JsonNode facts) {}

  public record Answer(String status, String message, String tool, List<Evidence> evidence) {}

  private final IntentModel model;
  private final ReadTools tools;
  private final ObjectMapper mapper;
  private final Semaphore admission = new Semaphore(2);
  private final ToolBudget budget = new ToolBudget(java.time.Clock.systemUTC());

  public AssistantService(IntentModel model, ReadTools tools, ObjectMapper mapper) {
    this.model = model;
    this.tools = tools;
    this.mapper = mapper;
  }

  public Answer answer(Actor actor, String question) {
    if (question == null || question.isBlank() || question.length() > 1000)
      throw new DomainException(400, "Question must contain 1–1000 characters");
    budget.admit(actor.id());
    var explicit = ExplicitRead.resolve(question);
    if (explicit != null && explicit.tool().equals("abstain")) return abstain();
    boolean usesModel = explicit == null;
    if (usesModel && !admission.tryAcquire()) return unavailable();
    try {
      String name;
      JsonNode args;
      if (usesModel) {
        String output = model.plan(question);
        if (output == null || output.length() > 2048) return abstain();
        JsonNode plan =
            mapper.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(output);
        if (plan == null
            || !plan.isObject()
            || plan.size() != 2
            || !plan.path("tool").isTextual()
            || !plan.path("arguments").isObject()) return abstain();
        name = plan.path("tool").asText();
        args = plan.path("arguments");
      } else {
        name = explicit.tool();
        args = mapper.createObjectNode().put("id", explicit.id());
      }
      if (name.equals("abstain")) return abstain();
      // UUIDs must come from the user's question. The model cannot manufacture object identifiers.
      if (name.equals("get_product") || name.equals("get_order")) {
        String id = args.path("id").asText();
        if (!question.toLowerCase(Locale.ROOT).contains(id.toLowerCase(Locale.ROOT))
            || id.isBlank()) return abstain();
      }
      if (name.equals("search_products")) {
        String query = args.path("query").asText();
        if (query.isBlank() || !question.contains(query)) return abstain();
      }
      JsonNode data = mapper.valueToTree(tools.call(actor, name, args));
      var evidence = new ArrayList<Evidence>();
      if (name.equals("search_products")) {
        for (JsonNode hit : data) {
          JsonNode source = hit.path("source");
          evidence.add(
              evidence(
                  "product",
                  source.path("aggregate_id").asText(),
                  source.path("aggregate_version").asLong(),
                  source.path("facts").path("product")));
        }
      } else if (name.equals("list_my_orders")) {
        for (JsonNode row : data) evidence.add(row("order", row));
      } else evidence.add(row(name.equals("get_order") ? "order" : "product", data));
      if (evidence.isEmpty()) return abstain();
      return new Answer(
          "answered",
          name.equals("list_my_orders")
              ? "Estos son hasta 20 de tus pedidos, ordenados por identificador. Consulta cada referencia para ver su estado actual."
              : "Estos son los datos comprobados en la fuente. Cada referencia identifica la entidad y su versión en el momento de la consulta.",
          name,
          List.copyOf(evidence));
    } catch (DomainException denied) {
      if (denied.status() == 401) throw denied;
      return denied.status() == 503 || denied.status() == 429 ? unavailable() : abstain();
    } catch (IllegalArgumentException
        | com.fasterxml.jackson.core.JsonProcessingException invalid) {
      return abstain();
    } catch (RuntimeException failure) {
      return unavailable();
    } finally {
      if (usesModel) admission.release();
    }
  }

  private Evidence row(String type, JsonNode row) {
    var facts = row.deepCopy();
    ((com.fasterxml.jackson.databind.node.ObjectNode) facts)
        .remove(List.of("tenantId", "customerId"));
    return evidence(type, row.path("id").asText(), row.path("version").asLong(), facts);
  }

  private Evidence evidence(String type, String id, long version, JsonNode facts) {
    if (version < 1 || facts.isMissingNode() || facts.isNull())
      throw new IllegalArgumentException("Missing evidence");
    UUID.fromString(id);
    return new Evidence(
        type,
        id,
        version,
        "/api/v1/" + (type.equals("product") ? "products/" : "orders/") + id,
        facts);
  }

  private Answer abstain() {
    return new Answer(
        "abstained",
        "No dispongo de evidencia autorizada suficiente para responder. Puedo buscar productos o consultar productos y pedidos por su identificador.",
        "",
        List.of());
  }

  private Answer unavailable() {
    return new Answer(
        "unavailable",
        "El asistente no está disponible temporalmente. Puedes seguir usando el catálogo y tus pedidos.",
        "",
        List.of());
  }
}
