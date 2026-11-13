package com.jasato.search;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.*;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class MaintenanceContractTest {
  @Test
  void adminCredentialNeverAcceptsSearchCredentialOrDisabledConfiguration() throws Exception {
    var service = mock(Reconciliation.class);
    UUID run = UUID.randomUUID();
    String token = UUID.randomUUID().toString();
    when(service.start()).thenReturn(run);
    when(service.status(run)).thenReturn(Map.of("phase", "complete"));
    var mvc = MockMvcBuilders.standaloneSetup(new ReconciliationController(service, token)).build();
    String path = "/internal/v1/admin/reconcile";
    mvc.perform(post(path)).andExpect(status().isUnauthorized());
    mvc.perform(post(path).header("Authorization", "Bearer " + UUID.randomUUID()))
        .andExpect(status().isUnauthorized());
    verifyNoInteractions(service);
    mvc.perform(post(path).header("Authorization", "Bearer " + token)).andExpect(status().isOk());
    mvc.perform(get(path + "/" + run).header("Authorization", "Bearer " + token))
        .andExpect(status().isOk());
    mvc.perform(get(path + "/" + run)).andExpect(status().isUnauthorized());
    MockMvcBuilders.standaloneSetup(new ReconciliationController(service, ""))
        .build()
        .perform(post(path).header("Authorization", "Bearer "))
        .andExpect(status().isUnauthorized());
  }

  @Test
  void sourceAndQdrantMalformedSuccessFailClosed() throws Exception {
    var body = new AtomicReference<>("{}");
    var code = new AtomicInteger(200);
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          var path = exchange.getRequestURI().getPath();
          String response =
              path.equals("/collections/" + VectorIndex.COLLECTION)
                  ? "{\"result\":{\"config\":{\"params\":{\"vectors\":{\"size\":1024,\"distance\":\"Cosine\"}}}}}"
                  : body.get();
          byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
          int status = path.equals("/collections/" + VectorIndex.COLLECTION) ? 200 : code.get();
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(status, status == 204 ? -1 : bytes.length);
          if (status != 204) exchange.getResponseBody().write(bytes);
          exchange.close();
        });
    server.start();
    try {
      String url = "http://127.0.0.1:" + server.getAddress().getPort();
      var source = new SourceClient(url, UUID.randomUUID().toString());
      var vectors = new VectorIndex(url, "");
      UUID tenant = UUID.randomUUID(), id = UUID.randomUUID();
      var point = new com.fasterxml.jackson.databind.node.TextNode(id.toString());
      for (String invalid :
          List.of("", "{}", "null", "{\"result\":{}}", "{\"result\":[]}", "{\"result\":[{},{}]}")) {
        body.set(invalid);
        assertThatThrownBy(() -> source.get(tenant, "product", id))
            .isInstanceOf(RuntimeException.class);
        if (!invalid.equals("{\"result\":[]}"))
          assertThatThrownBy(() -> vectors.point(point)).isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> vectors.scroll(null)).isInstanceOf(RuntimeException.class);
      }
      code.set(204);
      assertThatThrownBy(() -> source.get(tenant, "product", id))
          .isInstanceOf(PermanentIndexException.class);
      assertThatThrownBy(() -> vectors.point(point)).isInstanceOf(RuntimeException.class);
      assertThatThrownBy(() -> vectors.scroll(null)).isInstanceOf(RuntimeException.class);
      code.set(200);
      for (String invalid :
          List.of(
              "{\"result\":{\"points\":[]}}",
              "{\"result\":{\"points\":[{}],\"next_page_offset\":null}}",
              "{\"result\":{\"points\":[],\"next_page_offset\":{}}}")) {
        body.set(invalid);
        assertThatThrownBy(() -> vectors.scroll(null)).isInstanceOf(IllegalStateException.class);
      }
      body.set("{\"result\":[{\"id\":\"other\"}]}");
      assertThatThrownBy(() -> vectors.point(point)).isInstanceOf(IllegalStateException.class);
      var json = new com.fasterxml.jackson.databind.ObjectMapper();
      var valid =
          json.valueToTree(new Projection(tenant, "product", id, 1, false, null, "title", "text"));
      for (String field :
          List.of(
              "deleted",
              "aggregate_version",
              "title",
              "text",
              "tenant_id",
              "aggregate_id",
              "aggregate_type")) {
        var invalid = valid.deepCopy();
        ((com.fasterxml.jackson.databind.node.ObjectNode) invalid).remove(field);
        body.set(invalid.toString());
        assertThatThrownBy(() -> source.get(tenant, "product", id))
            .isInstanceOf(RuntimeException.class);
      }
      for (Object version : List.of(0, -1, "one")) {
        var invalid = valid.deepCopy();
        ((com.fasterxml.jackson.databind.node.ObjectNode) invalid)
            .set("aggregate_version", json.valueToTree(version));
        body.set(invalid.toString());
        assertThatThrownBy(() -> source.get(tenant, "product", id))
            .isInstanceOf(RuntimeException.class);
      }
      var invalid = valid.deepCopy();
      ((com.fasterxml.jackson.databind.node.ObjectNode) invalid).put("tenant_id", "not-uuid");
      body.set(invalid.toString());
      assertThatThrownBy(() -> source.get(tenant, "product", id))
          .isInstanceOf(PermanentIndexException.class);
    } finally {
      server.stop(0);
    }
  }
}
