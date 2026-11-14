package com.jasato.search;

import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

@Component
@Profile("!migrate")
public class SourceClient {
  private final RestClient client;
  private final RestClient inventoryClient;

  public SourceClient(String url, String token) {
    this(url, token, "");
  }

  @org.springframework.beans.factory.annotation.Autowired
  public SourceClient(
      @Value("${index.source-url}") String url,
      @Value("${index.service-token}") String token,
      @Value("${index.admin-token:}") String adminToken) {
    if (token.length() < 32)
      throw new IllegalArgumentException("Index service credential required");
    client =
        IndexConfig.http(5).baseUrl(url).defaultHeader("Authorization", "Bearer " + token).build();
    inventoryClient =
        IndexConfig.http(5)
            .baseUrl(url)
            .defaultHeader("Authorization", "Bearer " + adminToken)
            .build();
  }

  public void inventory(UUID run) {
    inventoryClient.put().uri("/internal/v1/inventory/{run}", run).retrieve().toBodilessEntity();
  }

  public com.fasterxml.jackson.databind.JsonNode inventoryPage(UUID run, long after) {
    return inventoryClient
        .get()
        .uri("/internal/v1/inventory/{run}?after={after}&limit=100", run, after)
        .retrieve()
        .body(com.fasterxml.jackson.databind.JsonNode.class);
  }

  public Projection get(UUID tenant, String type, UUID id) {
    try {
      var raw =
          client
              .get()
              .uri("/internal/v1/projections/{tenant}/{type}/{id}", tenant, type, id)
              .retrieve()
              .body(String.class);
      var body =
          raw == null
              ? null
              : new com.fasterxml.jackson.databind.ObjectMapper()
                  .enable(
                      com.fasterxml.jackson.databind.DeserializationFeature
                          .USE_BIG_DECIMAL_FOR_FLOATS)
                  .readTree(raw);
      if (body == null
          || !body.isObject()
          || !body.path("deleted").isBoolean()
          || !body.path("aggregate_version").isIntegralNumber()
          || body.path("aggregate_version").asLong() < 1
          || !body.path("title").isTextual()
          || !body.path("text").isTextual())
        throw new PermanentIndexException("Invalid source projection response");
      try {
        var projection =
            new com.fasterxml.jackson.databind.ObjectMapper()
                .disable(com.fasterxml.jackson.databind.DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                .disable(com.fasterxml.jackson.databind.MapperFeature.ALLOW_COERCION_OF_SCALARS)
                .treeToValue(body, Projection.class);
        if (!tenant.equals(projection.tenantId())
            || !type.equals(projection.type())
            || !id.equals(projection.id()))
          throw new PermanentIndexException("Source identity mismatch");
        return projection;
      } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
        throw new PermanentIndexException("Invalid source projection response");
      }
    } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
      throw new PermanentIndexException("Invalid source projection response");
    } catch (HttpClientErrorException.NotFound absent) {
      return null;
    }
  }
}
