package com.jasato.search;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.health.contributor.Status;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class ContractTest {
  final ObjectMapper json = new ObjectMapper();
  final UUID tenant = UUID.randomUUID(), id = UUID.randomUUID();

  Map<String, Object> event() {
    var map = new HashMap<String, Object>();
    map.put("event_id", UUID.randomUUID().toString());
    map.put("tenant_id", tenant.toString());
    map.put("aggregate_type", "product");
    map.put("aggregate_id", id.toString());
    map.put("aggregate_version", 1);
    map.put("event_type", "product.created");
    map.put("schema_version", 1);
    map.put("occurred_at", "2026-11-13T00:00:00Z");
    return map;
  }

  Notification parse(Map<String, Object> map) throws Exception {
    return Notification.parse(
        json, json.writeValueAsString(map), tenant + ":product:" + id, "legacy.events.product");
  }

  @Test
  void validatesStrictRoutingAndContract() throws Exception {
    assertThat(parse(event()).version()).isEqualTo(1);
    var mutations =
        List.of(
            Map.entry("schema_version", (Object) 2),
            Map.entry("schema_version", (Object) 1.5),
            Map.entry("aggregate_type", (Object) "invoice"),
            Map.entry("aggregate_version", (Object) 0),
            Map.entry("aggregate_version", (Object) 1.5),
            Map.entry(
                "aggregate_version", (Object) new java.math.BigInteger("9223372036854775808")),
            Map.entry("event_type", (Object) ""),
            Map.entry("event_type", (Object) 42),
            Map.entry("unexpected", (Object) "PII"),
            Map.entry("event_id", (Object) "invalid"),
            Map.entry("occurred_at", (Object) "yesterday"));
    for (var mutation : mutations) {
      var body = event();
      body.put(mutation.getKey(), mutation.getValue());
      assertThatThrownBy(() -> parse(body)).isInstanceOf(Exception.class);
    }
    for (String raw : List.of("", "null", "[]", "true", json.writeValueAsString(event()) + " {}"))
      assertThatThrownBy(() -> Notification.parse(json, raw, "key", "topic"))
          .isInstanceOf(Exception.class);
    String body = json.writeValueAsString(event());
    assertThatThrownBy(() -> Notification.parse(json, body, "wrong", "legacy.events.product"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () -> Notification.parse(json, body, tenant + ":product:" + id, "legacy.events.order"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new IndexConfig().embeddings("http://localhost", "other"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SourceClient("http://localhost", "short"))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void internalEndpointAuthenticatesValidatesAndFailsClosed() throws Exception {
    var vector = mock(VectorIndex.class);
    var model = mock(EmbeddingModel.class);
    when(model.embed("query")).thenReturn(new float[1024]);
    when(vector.search(eq(Generation.LEGACY), eq(tenant), any(), eq(3), isNull()))
        .thenReturn(List.of(new VectorIndex.Candidate("product", id, 2, .9)));
    var controller =
        new SearchController(
            generations(), vector, model, "test-service-token-that-is-long-enough");
    MockMvc mvc =
        MockMvcBuilders.standaloneSetup(controller)
            .setMessageConverters(new MappingJackson2HttpMessageConverter())
            .build();
    String auth = "Bearer test-service-token-that-is-long-enough";
    mvc.perform(post("/internal/v1/search").contentType("application/json").content("{}"))
        .andExpect(status().isUnauthorized());
    for (var query :
        List.of(
            new SearchController.Query(null, "query", 1, "OPERATOR", null),
            new SearchController.Query(tenant, null, 1, "OPERATOR", null),
            new SearchController.Query(tenant, " ", 1, "OPERATOR", null),
            new SearchController.Query(tenant, "x".repeat(201), 1, "OPERATOR", null),
            new SearchController.Query(tenant, "query", 0, "OPERATOR", null),
            new SearchController.Query(tenant, "query", 101, "OPERATOR", null))) {
      mvc.perform(
              post("/internal/v1/search")
                  .header("Authorization", auth)
                  .contentType("application/json")
                  .content(json.writeValueAsBytes(query)))
          .andExpect(status().isBadRequest());
    }
    mvc.perform(
            post("/internal/v1/search")
                .header("Authorization", auth)
                .contentType("application/json")
                .content("broken"))
        .andExpect(status().isBadRequest());
    String request =
        json.writeValueAsString(new SearchController.Query(tenant, "query", 3, "OPERATOR", null));
    mvc.perform(
            post("/internal/v1/search")
                .header("Authorization", auth)
                .contentType("application/json")
                .content(request))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$[0].aggregate_version").value(2));
    when(model.embed("query")).thenThrow(new IllegalStateException("secret"));
    mvc.perform(
            post("/internal/v1/search")
                .header("Authorization", auth)
                .contentType("application/json")
                .content(request))
        .andExpect(status().isServiceUnavailable())
        .andExpect(
            content()
                .string(org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("secret"))));
    doThrow(new IllegalArgumentException()).when(model).embed("query");
    mvc.perform(
            post("/internal/v1/search")
                .header("Authorization", auth)
                .contentType("application/json")
                .content(request))
        .andExpect(status().isBadRequest());
  }

  @Test
  void readinessProbesDependenciesEachTime() {
    var vectors = mock(VectorIndex.class);
    ObjectProvider<KafkaReceiver> provider = mock(ObjectProvider.class);
    var health = new IndexDependenciesHealthIndicator(generations(), vectors, provider);
    assertThat(health.health().getStatus()).isEqualTo(Status.UP);
    var receiver = mock(KafkaReceiver.class);
    when(provider.getIfAvailable()).thenReturn(receiver);
    assertThat(health.health().getStatus()).isEqualTo(Status.DOWN);
    when(receiver.isConnected()).thenReturn(true);
    assertThat(health.health().getStatus()).isEqualTo(Status.UP);
    doThrow(new IllegalStateException()).when(vectors).verify(Generation.LEGACY);
    assertThat(health.health().getStatus()).isEqualTo(Status.DOWN);
  }

  private Generations generations() {
    var service = mock(Generations.class);
    when(service.read(any()))
        .thenAnswer(
            invocation ->
                ((java.util.function.Function<Generation, Object>) invocation.getArgument(0))
                    .apply(Generation.LEGACY));
    return service;
  }
}
