package com.jasato.legacy.projection;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jasato.legacy.domain.CatalogService;
import com.jasato.legacy.domain.DomainException;
import com.jasato.legacy.domain.OrderService;
import com.jasato.legacy.security.Actor;
import com.jasato.legacy.security.IdentityService;
import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class SourceSearchService {
  private final ObjectMapper mapper;
  private final CatalogService catalog;
  private final OrderService orders;
  private final ProjectionService projections;
  private final IdentityService identities;
  private final String token;
  private final URI endpoint;
  private final HttpClient client =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

  public SourceSearchService(
      ObjectMapper mapper,
      CatalogService catalog,
      OrderService orders,
      ProjectionService projections,
      IdentityService identities,
      @Value("${index.service-token:}") String token,
      @Value("${index.search-base-url:http://search:8081}") String baseUrl) {
    this.mapper = mapper;
    this.catalog = catalog;
    this.orders = orders;
    this.projections = projections;
    this.identities = identities;
    this.token = token;
    this.endpoint = URI.create(baseUrl + "/internal/v1/search");
  }

  public record Hit(Projection source, double score) {}

  public List<Hit> search(Actor original, String query, int limit) {
    if (query == null || query.isBlank() || query.length() > 200 || limit < 1 || limit > 20)
      throw new DomainException(400, "Query must contain 1–200 characters and limit must be 1–20");
    if (token.length() < 32) throw unavailable();
    try {
      var request =
          traced(HttpRequest.newBuilder(endpoint))
              .timeout(Duration.ofSeconds(5))
              .header("Authorization", "Bearer " + token)
              .header("Content-Type", "application/json")
              .POST(
                  HttpRequest.BodyPublishers.ofByteArray(
                      mapper.writeValueAsBytes(
                          Map.of(
                              "tenant_id",
                              original.tenantId(),
                              "role",
                              original.role(),
                              "customer_id",
                              original.customerId() == null ? "" : original.customerId().toString(),
                              "query",
                              query.strip(),
                              "limit",
                              limit))))
              .build();
      // ofByteArray keeps the request timeout active until the whole bounded upstream response
      // arrives.
      var response = client.send(request, ignored -> new LimitedBody());
      if (response.statusCode() != 200 || response.body().length > 65536) throw unavailable();
      com.fasterxml.jackson.databind.JsonNode candidates =
          mapper
              .reader()
              .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
              .readTree(response.body());
      if (candidates == null || !candidates.isArray() || candidates.size() > 20)
        throw unavailable();
      // The network wait may outlive a permission change. Re-read the active identity afterwards.
      Actor actor =
          identities
              .findActive(original.id())
              .orElseThrow(() -> new DomainException(401, "Invalid credentials"));
      var hits = new ArrayList<Hit>();
      var seen = new HashSet<String>();
      for (var candidate : candidates) {
        String type = candidate.path("aggregate_type").asText();
        if (!type.equals("product") && !type.equals("order")) continue;
        UUID id = UUID.fromString(candidate.path("aggregate_id").asText());
        long version = candidate.path("aggregate_version").asLong(-1);
        double score = candidate.path("score").asDouble(Double.NaN);
        if (version < 1 || !Double.isFinite(score)) throw unavailable();
        if (!seen.add(type + id)) continue;
        try {
          var row = type.equals("product") ? catalog.product(actor, id) : orders.order(actor, id);
          if (((Number) row.get("version")).longValue() != version) continue;
          Projection source = projections.get(actor.tenantId(), type, id);
          if (!source.deleted() && source.aggregateVersion() == version)
            hits.add(new Hit(source, score));
        } catch (DomainException denied) {
          if (denied.status() != 404 && denied.status() != 403) throw denied;
        }
        if (hits.size() == limit) break;
      }
      return List.copyOf(hits);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw unavailable();
    } catch (IOException | IllegalArgumentException failure) {
      throw unavailable();
    }
  }

  public record Synchronization(
      long sourceVersion, long desiredVersion, long appliedVersion, String status) {}

  public Synchronization synchronization(Actor original, String type, UUID id) {
    if (!Set.of("product", "order").contains(type))
      throw new DomainException(400, "Invalid entity type");
    // Authorize before touching internal metadata and again after the network wait.
    if (type.equals("product")) catalog.product(original, id);
    else orders.order(original, id);
    if (token.length() < 32) throw unavailable();
    try {
      var request =
          HttpRequest.newBuilder(
                  endpoint.resolve(
                      "/internal/v1/visibility/" + original.tenantId() + "/" + type + "/" + id))
              .timeout(Duration.ofSeconds(5))
              .header("Authorization", "Bearer " + token)
              .GET()
              .build();
      var response = client.send(request, ignored -> new LimitedBody());
      if (response.statusCode() != 200) throw unavailable();
      com.fasterxml.jackson.databind.JsonNode body =
          mapper
              .reader()
              .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
              .readTree(response.body());
      if (body == null) throw unavailable();
      String status = body.path("status").asText();
      long desired = body.path("desired_version").asLong(-1),
          applied = body.path("applied_version").asLong(-1);
      if (!Set.of("not_observed", "pending", "applied", "quarantined").contains(status)
          || desired < 0
          || applied < 0) throw unavailable();
      Actor actor =
          identities
              .findActive(original.id())
              .orElseThrow(() -> new DomainException(401, "Invalid credentials"));
      var row = type.equals("product") ? catalog.product(actor, id) : orders.order(actor, id);
      return new Synchronization(
          ((Number) row.get("version")).longValue(), desired, applied, status);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw unavailable();
    } catch (IOException | IllegalArgumentException failure) {
      throw unavailable();
    }
  }

  private static HttpRequest.Builder traced(HttpRequest.Builder request) {
    String trace = com.jasato.legacy.TraceContext.current();
    if (trace != null) request.header("traceparent", trace);
    return request;
  }

  private static final class LimitedBody implements HttpResponse.BodySubscriber<byte[]> {
    private final HttpResponse.BodySubscriber<byte[]> delegate =
        HttpResponse.BodySubscribers.ofByteArray();
    private Flow.Subscription subscription;
    private int received;

    @Override
    public CompletionStage<byte[]> getBody() {
      return delegate.getBody();
    }

    @Override
    public void onSubscribe(Flow.Subscription value) {
      subscription = value;
      delegate.onSubscribe(value);
    }

    @Override
    public void onNext(List<ByteBuffer> buffers) {
      for (var buffer : buffers) received += buffer.remaining();
      if (received > 65536) {
        subscription.cancel();
        delegate.onError(new IOException("Response exceeds limit"));
      } else delegate.onNext(buffers);
    }

    @Override
    public void onError(Throwable failure) {
      delegate.onError(failure);
    }

    @Override
    public void onComplete() {
      delegate.onComplete();
    }
  }

  private static DomainException unavailable() {
    return new DomainException(503, "Search temporarily unavailable");
  }
}
