package com.jasato.search;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.ai.embedding.*;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class GenerationContractTest {
  @Test
  void closedDescriptorsRejectUnreviewedIdentityAndRenderRealVersionedDocuments() {
    UUID id = UUID.randomUUID();
    var good =
        new Generation(id, "legacy_test", VectorIndex.MODEL, 1024, "Cosine", "v2", "raw-v1", false);
    var p =
        new Projection(
            UUID.randomUUID(), "product", UUID.randomUUID(), 1, false, null, "title", "text");
    assertThat(good.document(p)).isEqualTo("Entity: product\ntitle\ntext");
    assertThat(Generation.LEGACY.document(p)).isEqualTo("title\ntext");
    assertThat(Generation.LEGACY.pointId(p)).isEqualTo(VectorIndex.pointId(p));
    assertThat(good.pointId(p)).isNotEqualTo(Generation.LEGACY.pointId(p));
    assertThat(
            new Generation(
                    UUID.randomUUID(),
                    "legacy_test2",
                    VectorIndex.MODEL,
                    1024,
                    "Cosine",
                    "v2",
                    "raw-v1",
                    false)
                .pointId(p))
        .isNotEqualTo(good.pointId(p));
    List<Runnable> invalid =
        List.of(
            () ->
                new Generation(
                    null, "legacy_test", VectorIndex.MODEL, 1024, "Cosine", "v2", "raw-v1", false),
            () ->
                new Generation(id, null, VectorIndex.MODEL, 1024, "Cosine", "v2", "raw-v1", false),
            () ->
                new Generation(
                    id, "../alias", VectorIndex.MODEL, 1024, "Cosine", "v2", "raw-v1", false),
            () -> new Generation(id, "legacy_test", "other", 1024, "Cosine", "v2", "raw-v1", false),
            () ->
                new Generation(
                    id, "legacy_test", VectorIndex.MODEL, 3, "Cosine", "v2", "raw-v1", false),
            () ->
                new Generation(
                    id, "legacy_test", VectorIndex.MODEL, 1024, "Dot", "v2", "raw-v1", false),
            () ->
                new Generation(
                    id, "legacy_test", VectorIndex.MODEL, 1024, "Cosine", "v999", "raw-v1", false),
            () ->
                new Generation(
                    id, "legacy_test", VectorIndex.MODEL, 1024, "Cosine", "v2", "other", false),
            () ->
                new Generation(
                    id, "legacy_test", VectorIndex.MODEL, 1024, "Cosine", "v2", "raw-v1", true),
            () ->
                new Generation(
                    Generation.LEGACY_ID,
                    "legacy_test",
                    VectorIndex.MODEL,
                    1024,
                    "Cosine",
                    "v1",
                    "raw-v1",
                    true),
            () ->
                new Generation(
                    Generation.LEGACY_ID,
                    VectorIndex.COLLECTION,
                    VectorIndex.MODEL,
                    1024,
                    "Cosine",
                    "v2",
                    "raw-v1",
                    true),
            () ->
                good.document(
                    new Projection(
                        p.tenantId(),
                        "product",
                        p.id(),
                        1,
                        false,
                        null,
                        "title",
                        "x".repeat(16001))));
    for (var action : invalid)
      assertThatThrownBy(action::run).isInstanceOf(PermanentIndexException.class);
  }

  @Test
  void checksActualDigestBeforeAndAfterEmbeddingIncludingFiniteDimensionContract()
      throws Exception {
    var json = new ObjectMapper();
    var response =
        new AtomicReference<>(
            Map.<String, Object>of(
                "models", List.of(Map.of("name", "bge-m3:567m", "digest", Generation.DIGEST))));
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/api/tags",
        e -> {
          byte[] body = json.writeValueAsBytes(response.get());
          e.getResponseHeaders().set("Content-Type", "application/json");
          e.sendResponseHeaders(200, body.length);
          e.getResponseBody().write(body);
          e.close();
        });
    server.start();
    try {
      var delegate = mock(EmbeddingModel.class);
      when(delegate.call(any()))
          .thenReturn(new EmbeddingResponse(List.of(new Embedding(new float[1024], 0))));
      var verified =
          new VerifiedEmbeddings(delegate, "http://127.0.0.1:" + server.getAddress().getPort());
      assertThat(verified.embed("query")).hasSize(1024);
      assertThat(verified.embed(new org.springframework.ai.document.Document("query")))
          .hasSize(1024);
      response.set(Map.of("models", List.of(Map.of("name", "bge-m3:567m", "digest", "wrong"))));
      assertThatThrownBy(() -> verified.embed("query")).isInstanceOf(PermanentIndexException.class);
      response.set(Map.of("models", List.of(Map.of("name", "other", "digest", Generation.DIGEST))));
      assertThatThrownBy(verified::verify).isInstanceOf(PermanentIndexException.class);
      response.set(Map.of());
      assertThatThrownBy(verified::verify).isInstanceOf(PermanentIndexException.class);
      response.set(
          Map.of("models", List.of(Map.of("name", "bge-m3:567m", "digest", Generation.DIGEST))));
      when(delegate.call(any()))
          .thenAnswer(
              i -> {
                response.set(Map.of());
                return new EmbeddingResponse(List.of(new Embedding(new float[1024], 0)));
              });
      assertThatThrownBy(() -> verified.embed("query")).isInstanceOf(PermanentIndexException.class);
      response.set(
          Map.of("models", List.of(Map.of("name", "bge-m3:567m", "digest", Generation.DIGEST))));
      doReturn(new EmbeddingResponse(List.of(new Embedding(new float[3], 0))))
          .when(delegate)
          .call(any());
      assertThatThrownBy(() -> verified.embed("query")).isInstanceOf(PermanentIndexException.class);
      float[] bad = new float[1024];
      bad[1] = Float.NaN;
      doReturn(new EmbeddingResponse(List.of(new Embedding(bad, 0)))).when(delegate).call(any());
      assertThatThrownBy(() -> verified.embed("query")).isInstanceOf(PermanentIndexException.class);
    } finally {
      server.stop(0);
    }
  }

  @Test
  void aliasProtocolRejectsMalformedAcknowledgementAndUnexpectedListShape() throws Exception {
    var response = new AtomicReference<>("{}");
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        e -> {
          e.getRequestBody().readAllBytes();
          byte[] body = response.get().getBytes(java.nio.charset.StandardCharsets.UTF_8);
          e.getResponseHeaders().set("Content-Type", "application/json");
          e.sendResponseHeaders(200, body.length);
          e.getResponseBody().write(body);
          e.close();
        });
    server.start();
    try {
      var vectors = new VectorIndex("http://127.0.0.1:" + server.getAddress().getPort(), "");
      for (String invalid :
          List.of(
              "",
              "null",
              "{}",
              "{\"status\":\"ok\",\"result\":false}",
              "{\"status\":\"ok\",\"result\":\"true\"}",
              "{\"status\":\"error\",\"result\":true}")) {
        response.set(invalid);
        assertThatThrownBy(() -> vectors.switchAlias(null, Generation.LEGACY))
            .isInstanceOf(RuntimeException.class);
      }
      response.set("{\"status\":\"ok\",\"result\":true}");
      vectors.switchAlias("old", Generation.LEGACY);
      for (String invalid :
          List.of(
              "",
              "{}",
              "{\"status\":\"ok\",\"result\":{\"aliases\":[{}]}}",
              "{\"status\":\"ok\",\"result\":{\"aliases\":[{\"alias_name\":\"legacy_search\"}]}}",
              "{\"status\":\"ok\",\"result\":{\"aliases\":[{\"alias_name\":\"legacy_search\",\"collection_name\":\"a\"},{\"alias_name\":\"legacy_search\",\"collection_name\":\"b\"}]}}")) {
        response.set(invalid);
        assertThatThrownBy(vectors::alias).isInstanceOf(RuntimeException.class);
      }
      response.set(
          "{\"status\":\"ok\",\"result\":{\"aliases\":[{\"alias_name\":\"other\",\"collection_name\":\"a\"}]}}");
      assertThat(vectors.alias()).isNull();
    } finally {
      server.stop(0);
    }
  }

  @Test
  void adminRequiresDedicatedCredentialAndClosedInput() throws Exception {
    var service = mock(Generations.class);
    String token = "generation-admin-test-token-at-least-32";
    var mvc = MockMvcBuilders.standaloneSetup(new GenerationController(service, token)).build();
    String path = "/internal/v1/admin/generations/" + UUID.randomUUID();
    mvc.perform(get("/internal/v1/admin/generations")).andExpect(status().isUnauthorized());
    mvc.perform(
            post(path)
                .header("Authorization", "Bearer " + token)
                .contentType("application/json")
                .content("broken"))
        .andExpect(status().isBadRequest());
    mvc.perform(get(path).header("Authorization", "Bearer public-service-token"))
        .andExpect(status().isUnauthorized());
    mvc.perform(
            post(path)
                .header("Authorization", "Bearer " + token)
                .contentType("application/json")
                .content("{\"kind\":\"rebuild\",\"template\":\"v2\",\"extra\":true}"))
        .andExpect(status().isBadRequest());
    mvc.perform(
            post(path)
                .header("Authorization", "Bearer " + token)
                .contentType("application/json")
                .content("{\"kind\":42}"))
        .andExpect(status().isBadRequest());
    mvc.perform(
            post(path)
                .header("Authorization", "Bearer " + token)
                .contentType("application/json")
                .content("{\"kind\":\"rebuild\",\"template\":\"v2\"}"))
        .andExpect(status().isOk());
    mvc.perform(get(path).header("Authorization", "Bearer " + token)).andExpect(status().isOk());
    mvc.perform(get("/internal/v1/admin/generations").header("Authorization", "Bearer " + token))
        .andExpect(status().isOk());
    when(service.status()).thenThrow(new IllegalStateException("private dependency message"));
    mvc.perform(get("/internal/v1/admin/generations").header("Authorization", "Bearer " + token))
        .andExpect(status().isServiceUnavailable())
        .andExpect(
            content()
                .string(
                    org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("private"))));
    var disabled = MockMvcBuilders.standaloneSetup(new GenerationController(service, "")).build();
    disabled.perform(get(path)).andExpect(status().isUnauthorized());
  }
}
