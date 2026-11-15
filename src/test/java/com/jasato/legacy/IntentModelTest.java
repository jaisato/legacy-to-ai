package com.jasato.legacy;

import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jasato.legacy.assistant.ConfiguredIntentModel;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class IntentModelTest {
  @Test
  void oversizedAndFailedProviderResponsesAreRejectedWithoutRetry() throws Exception {
    for (int status : new int[] {200, 500}) {
      var calls = new java.util.concurrent.atomic.AtomicInteger();
      var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      server.createContext(
          "/v1/chat/completions",
          exchange -> {
            calls.incrementAndGet();
            byte[] body = "x".repeat(65537).getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
          });
      server.start();
      try {
        var model =
            new ConfiguredIntentModel(
                "http://127.0.0.1:" + server.getAddress().getPort(), "test", "local");
        assertThatThrownBy(() -> model.plan("x")).isInstanceOf(RuntimeException.class);
        assertThat(calls.get()).isEqualTo(1);
      } finally {
        server.stop(0);
      }
    }
  }

  @Test
  void springAiUsesOnlyQuestionAndNoAutomaticTools() throws Exception {
    var captured = new AtomicReference<String>();
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    var mapper = new ObjectMapper();
    server.createContext(
        "/v1/chat/completions",
        exchange -> {
          captured.set(
              new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          byte[] response =
              mapper.writeValueAsBytes(
                  Map.of(
                      "id",
                      "test",
                      "object",
                      "chat.completion",
                      "created",
                      1,
                      "model",
                      "test",
                      "choices",
                      List.of(
                          Map.of(
                              "index",
                              0,
                              "finish_reason",
                              "stop",
                              "message",
                              Map.of(
                                  "role",
                                  "assistant",
                                  "content",
                                  "{\"tool\":\"abstain\",\"arguments\":{}}")))));
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, response.length);
          exchange.getResponseBody().write(response);
          exchange.close();
        });
    server.start();
    try {
      var model =
          new ConfiguredIntentModel(
              "http://127.0.0.1:" + server.getAddress().getPort(), "test", "provider-key");
      assertThat(model.plan("Mis pedidos")).contains("abstain");
      var sent = mapper.readTree(captured.get());
      assertThat(sent.path("messages").size()).isEqualTo(2);
      assertThat(sent.path("messages").get(1).path("content").asText()).isEqualTo("Mis pedidos");
      assertThat(sent.hasNonNull("tools")).isFalse();
      assertThat(sent.path("max_tokens").asInt()).isEqualTo(256);
      assertThat(captured.get()).doesNotContain("provider-key");
    } finally {
      server.stop(0);
    }
    assertThatThrownBy(() -> new ConfiguredIntentModel("", "model", "local").plan("x"))
        .isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> new ConfiguredIntentModel("http://localhost", "", "local").plan("x"))
        .isInstanceOf(IllegalStateException.class);
  }
}
