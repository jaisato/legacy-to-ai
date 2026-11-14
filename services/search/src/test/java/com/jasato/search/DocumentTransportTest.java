package com.jasato.search;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;
import org.springframework.ai.embedding.EmbeddingModel;

class DocumentTransportTest {
  @Test
  void actualSdkLegacyAndQueryRequestsShareV3ContextWithoutChangingUnicodeInput() throws Exception {
    var json = new ObjectMapper();
    var requests = new ArrayList<com.fasterxml.jackson.databind.JsonNode>();
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/api/tags",
        e -> {
          byte[] bytes =
              json.writeValueAsBytes(
                  Map.of(
                      "models",
                      List.of(Map.of("name", "bge-m3:567m", "digest", Generation.DIGEST))));
          e.getResponseHeaders().set("Content-Type", "application/json");
          e.sendResponseHeaders(200, bytes.length);
          e.getResponseBody().write(bytes);
          e.close();
        });
    server.createContext(
        "/api/embed",
        e -> {
          byte[] input = e.getRequestBody().readAllBytes();
          assertThat(Integer.parseInt(e.getRequestHeaders().getFirst("Content-Length")))
              .isEqualTo(input.length);
          requests.add(json.readTree(input));
          byte[] bytes = json.writeValueAsBytes(Map.of("embeddings", List.of(new float[1024])));
          e.getResponseHeaders().set("Content-Type", "application/json");
          e.sendResponseHeaders(200, bytes.length);
          e.getResponseBody().write(bytes);
          e.close();
        });
    try {
      server.start();
      String url = "http://127.0.0.1:" + server.getAddress().getPort();
      var model = (VerifiedEmbeddings) new IndexConfig().embeddings(url, "bge-m3:567m");
      var p = BoundedDocumentTest.product("Café 😀", "catàleg");
      String legacy = Generation.LEGACY.document(p),
          query = "¿Café català 😀?",
          selected = BoundedDocument.render(p, 0).content();
      HttpBudget.run(() -> model.embed(legacy));
      model.embed(query);
      model.embedDocument(selected, end());
      assertThat(requests).hasSize(3);
      assertThat(requests.get(0).path("input").get(0).asText()).isEqualTo(legacy);
      assertThat(requests.get(1).path("input").get(0).asText()).isEqualTo(query);
      assertThat(requests.get(2).path("input").asText()).isEqualTo(selected);
      for (var request : requests) {
        assertThat(request.path("options")).isEqualTo(json.valueToTree(Map.of("num_ctx", 8192)));
        assertThat(request.path("truncate").isBoolean()).isTrue();
        assertThat(request.path("truncate").asBoolean()).isFalse();
        assertThat(request.path("model").asText()).isEqualTo("bge-m3:567m");
      }
      assertThat(
              IndexConfig.embeddingHttp(3)
                  .build()
                  .get()
                  .uri(url + "/api/tags")
                  .retrieve()
                  .body(com.fasterxml.jackson.databind.JsonNode.class)
                  .path("models")
                  .size())
          .isEqualTo(1);
      assertThatThrownBy(
              () ->
                  IndexConfig.embeddingHttp(3)
                      .build()
                      .post()
                      .uri(url + "/api/embed")
                      .body(List.of("not-an-object"))
                      .retrieve()
                      .body(String.class))
          .isInstanceOf(org.springframework.web.client.RestClientException.class);
      // Unknown option shapes must fail before a request can reach the peer.
      for (Object options : List.of("invalid", List.of(), 123, json.nullNode()))
        assertThatThrownBy(
                () ->
                    IndexConfig.embeddingHttp(3)
                        .build()
                        .post()
                        .uri(url + "/api/embed")
                        .body(
                            Map.of(
                                "model", "bge-m3:567m", "input", "unchanged", "options", options))
                        .retrieve()
                        .body(String.class))
            .isInstanceOf(org.springframework.web.client.RestClientException.class);
      assertThat(requests).hasSize(3);
      IndexConfig.embeddingHttp(3)
          .build()
          .post()
          .uri(url + "/api/embed")
          .body(
              Map.of(
                  "model",
                  "bge-m3:567m",
                  "input",
                  "unaltered",
                  "truncate",
                  false,
                  "options",
                  Map.of("num_ctx", 4096, "num_thread", 2)))
          .retrieve()
          .body(String.class);
      assertThat(requests.getLast().path("options"))
          .isEqualTo(json.valueToTree(Map.of("num_ctx", 8192, "num_thread", 2)));
      assertThat(requests.getLast().path("input").asText()).isEqualTo("unaltered");
      IndexConfig.embeddingHttp(3)
          .build()
          .post()
          .uri(url + "/api/embed")
          .body(Map.of("model", "bge-m3:567m", "input", "no-options"))
          .retrieve()
          .body(String.class);
      assertThat(requests.getLast().path("options"))
          .isEqualTo(json.valueToTree(Map.of("num_ctx", 8192)));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void exactLengthOnlyAndManifestFailureNeverBecomeFallback() throws Exception {
    var json = new ObjectMapper();
    var status = new AtomicInteger(400);
    var body =
        new AtomicReference<Object>(Map.of("error", "the input length exceeds the context length"));
    var tagsStatus = new AtomicInteger(200);
    var tags =
        new AtomicReference<Object>(
            Map.of("models", List.of(Map.of("name", "bge-m3:567m", "digest", Generation.DIGEST))));
    var calls = new AtomicInteger();
    var mismatchAfter = new AtomicBoolean();
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/api/tags",
        e -> {
          byte[] bytes = json.writeValueAsBytes(tags.get());
          e.sendResponseHeaders(tagsStatus.get(), bytes.length);
          e.getResponseBody().write(bytes);
          e.close();
        });
    server.createContext(
        "/api/embed",
        e -> {
          calls.incrementAndGet();
          var request = json.readTree(e.getRequestBody());
          assertThat(request.path("truncate").asBoolean()).isFalse();
          assertThat(request.path("options").path("num_ctx").asInt()).isEqualTo(8192);
          if (mismatchAfter.get()) tags.set(Map.of("models", List.of()));
          byte[] bytes =
              body.get() instanceof byte[] raw ? raw : json.writeValueAsBytes(body.get());
          e.sendResponseHeaders(status.get(), bytes.length);
          e.getResponseBody().write(bytes);
          e.close();
        });
    server.start();
    try {
      var model =
          new VerifiedEmbeddings(
              mock(EmbeddingModel.class), "http://127.0.0.1:" + server.getAddress().getPort());
      assertThatThrownBy(() -> model.embedDocument("x", end()))
          .isExactlyInstanceOf(VerifiedEmbeddings.ContextTooLong.class);
      for (Object error :
          List.of(
              Map.of("error", "other"),
              Map.of("error", 123),
              List.of("error"),
              Map.of("error", "the input length exceeds the context length "))) {
        body.set(error);
        assertThatThrownBy(() -> model.embedDocument("x", end()))
            .isInstanceOf(IllegalStateException.class);
      }
      body.set("{invalid".getBytes(java.nio.charset.StandardCharsets.UTF_8));
      assertThatThrownBy(() -> model.embedDocument("x", end()))
          .isInstanceOf(IllegalStateException.class);
      body.set(Map.of("error", "the input length exceeds the context length"));
      status.set(503);
      assertThatThrownBy(() -> model.embedDocument("x", end()))
          .isInstanceOf(IllegalStateException.class);
      status.set(400);
      mismatchAfter.set(true);
      assertThatThrownBy(() -> model.embedDocument("x", end()))
          .isInstanceOf(PermanentIndexException.class);
      int before = calls.get();
      tagsStatus.set(400);
      tags.set(body.get());
      assertThatThrownBy(() -> model.embedDocument("x", end()))
          .isInstanceOf(IllegalStateException.class);
      assertThat(calls.get()).isEqualTo(before);
      tagsStatus.set(200);
      tags.set(Map.of("models", Map.of("name", "bge-m3:567m")));
      assertThatThrownBy(() -> model.embedDocument("x", end()))
          .isInstanceOf(PermanentIndexException.class);
      tags.set(
          Map.of("models", List.of(Map.of("name", "bge-m3:567m", "digest", Generation.DIGEST))));
      mismatchAfter.set(false);
      status.set(200);
      body.set(Map.of("embeddings", List.of(new float[1024])));
      assertThat(model.embedDocument("x", end())).hasSize(1024);
      for (Object bad :
          List.of(
              Map.of(),
              Map.of("embeddings", List.of()),
              Map.of("embeddings", List.of(List.of(1))),
              Map.of("embeddings", List.of(Collections.nCopies(1024, "bad"))))) {
        body.set(bad);
        assertThatThrownBy(() -> model.embedDocument("x", end()))
            .isInstanceOf(IllegalStateException.class);
      }
      assertThatThrownBy(() -> model.embedDocument("x", System.nanoTime() - 1))
          .isInstanceOf(IllegalStateException.class);
    } finally {
      server.stop(0);
    }
  }

  @Test
  void sourceReadAndModelCallsShareRemainingBudgetAndPreserveExactMoney() throws Exception {
    var json = new ObjectMapper();
    var p = BoundedDocumentTest.product("name", "description");
    var exact =
        new Projection(
            p.tenantId(),
            p.type(),
            p.id(),
            1,
            false,
            null,
            p.title(),
            p.text(),
            new Projection.Facts(
                1,
                new Projection.Product(
                    "name", "description", "sku", new java.math.BigDecimal("999999999999.99"), 1),
                null));
    var delay = new AtomicInteger();
    var embeds = new AtomicInteger();
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        e -> {
          try {
            Thread.sleep(delay.get());
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
          }
          Object payload;
          if (e.getRequestURI().getPath().contains("projections")) payload = exact;
          else if (e.getRequestURI().getPath().equals("/api/tags"))
            payload =
                Map.of(
                    "models", List.of(Map.of("name", "bge-m3:567m", "digest", Generation.DIGEST)));
          else {
            embeds.incrementAndGet();
            payload = Map.of("embeddings", List.of(new float[1024]));
          }
          byte[] bytes = json.writeValueAsBytes(payload);
          e.getResponseHeaders().set("Content-Type", "application/json");
          e.sendResponseHeaders(200, bytes.length);
          e.getResponseBody().write(bytes);
          e.close();
        });
    server.start();
    try {
      String url = "http://127.0.0.1:" + server.getAddress().getPort();
      var source = new SourceClient(url, "x".repeat(32));
      var read = source.get(p.tenantId(), p.type(), p.id());
      assertThat(read.facts().product().price()).isEqualByComparingTo("999999999999.99");
      assertThat(BoundedDocument.render(read, 0).content()).contains("999999999999.99");
      var model = new VerifiedEmbeddings(mock(EmbeddingModel.class), url);
      delay.set(300);
      var holder =
          new org.springframework.jdbc.datasource.ConnectionHolder(mock(java.sql.Connection.class));
      holder.setTimeoutInMillis(2800);
      Object key = new Object();
      org.springframework.transaction.support.TransactionSynchronizationManager.bindResource(
          key, holder);
      long started = System.nanoTime();
      try {
        assertThatThrownBy(
                () ->
                    HttpBudget.run(
                        () -> {
                          var projection = source.get(p.tenantId(), p.type(), p.id());
                          model.embedDocument(
                              BoundedDocument.render(projection, 0).content(),
                              HttpBudget.deadline(end()));
                        }))
            .isInstanceOf(RuntimeException.class);
        assertThat(Duration.ofNanos(System.nanoTime() - started).toMillis()).isLessThan(1400);
        assertThat(embeds.get()).isLessThanOrEqualTo(1);
      } finally {
        org.springframework.transaction.support.TransactionSynchronizationManager.unbindResource(
            key);
      }
    } finally {
      server.stop(0);
    }
  }

  @Test
  void manifestRetainsThreeSecondCapInsideLongerDocumentBudget() throws Exception {
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/api/tags",
        e -> {
          e.sendResponseHeaders(200, 100);
          try {
            for (int i = 0; i < 10; i++) {
              e.getResponseBody().write(' ');
              e.getResponseBody().flush();
              Thread.sleep(500);
            }
          } catch (Exception ignored) {
          } finally {
            e.close();
          }
        });
    server.start();
    try {
      var model =
          new VerifiedEmbeddings(
              mock(EmbeddingModel.class), "http://127.0.0.1:" + server.getAddress().getPort());
      long started = System.nanoTime();
      assertThatThrownBy(() -> model.embedDocument("x", started + Duration.ofSeconds(15).toNanos()))
          .isInstanceOf(IllegalStateException.class);
      assertThat(Duration.ofNanos(System.nanoTime() - started).toMillis()).isLessThan(4000);
    } finally {
      server.stop(0);
    }
  }

  @Test
  void interruptedCallerStopsWaitingAndPreservesInterruptStatus() throws Exception {
    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        e -> {
          e.sendResponseHeaders(200, 10);
          entered.countDown();
          try {
            release.await(3, java.util.concurrent.TimeUnit.SECONDS);
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
          }
          e.close();
        });
    server.start();
    var result = new AtomicReference<Throwable>();
    var interrupted = new AtomicBoolean();
    var caller =
        new Thread(
            () -> {
              try {
                HttpBudget.run(
                    () ->
                        IndexConfig.http(5)
                            .build()
                            .get()
                            .uri("http://127.0.0.1:" + server.getAddress().getPort())
                            .retrieve()
                            .body(String.class));
              } catch (Throwable failure) {
                result.set(failure);
                interrupted.set(Thread.currentThread().isInterrupted());
              }
            });
    try {
      caller.start();
      assertThat(entered.await(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      caller.interrupt();
      caller.join(1500);
      assertThat(caller.isAlive()).isFalse();
      assertThat(result.get())
          .isInstanceOf(org.springframework.web.client.RestClientException.class);
      assertThat(interrupted.get()).isTrue();
    } finally {
      release.countDown();
      caller.interrupt();
      caller.join(3000);
      server.stop(0);
    }
  }

  @Test
  void boundedSubscriberCancelsOverflowAndPropagatesFailure() {
    var subscriber = HttpBudget.body();
    var subscription = mock(java.util.concurrent.Flow.Subscription.class);
    subscriber.onSubscribe(subscription);
    subscriber.onNext(List.of(java.nio.ByteBuffer.wrap(new byte[8 * 1024 * 1024 + 1])));
    verify(subscription).cancel();
    assertThatThrownBy(() -> subscriber.getBody().toCompletableFuture().join())
        .hasRootCauseInstanceOf(java.io.IOException.class);
    var failure = HttpBudget.body();
    failure.onSubscribe(subscription);
    failure.onError(new java.io.IOException("disconnect"));
    assertThatThrownBy(() -> failure.getBody().toCompletableFuture().join())
        .hasRootCauseMessage("disconnect");
  }

  static long end() {
    return System.nanoTime() + Duration.ofSeconds(3).toNanos();
  }

  @Test
  void totalResponseDeadlineStopsDrippedBodyAndHonorsRemainingTransaction() throws Exception {
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        e -> {
          e.sendResponseHeaders(200, 10);
          try {
            for (int i = 0; i < 10; i++) {
              e.getResponseBody().write(' ');
              e.getResponseBody().flush();
              Thread.sleep(300);
            }
          } catch (Exception ignored) {
          } finally {
            e.close();
          }
        });
    server.start();
    try {
      String url = "http://127.0.0.1:" + server.getAddress().getPort();
      long start = System.nanoTime();
      assertThatThrownBy(
              () ->
                  HttpBudget.run(
                      () ->
                          IndexConfig.http(1).build().get().uri(url).retrieve().body(String.class)))
          .isInstanceOf(org.springframework.web.client.RestClientException.class);
      assertThat(Duration.ofNanos(System.nanoTime() - start).toMillis()).isLessThan(2000);
      var holder =
          new org.springframework.jdbc.datasource.ConnectionHolder(mock(java.sql.Connection.class));
      holder.setTimeoutInMillis(2100);
      Object key = new Object();
      org.springframework.transaction.support.TransactionSynchronizationManager.bindResource(
          key, holder);
      try {
        assertThat(HttpBudget.deadline(end()) - System.nanoTime())
            .isLessThan(Duration.ofMillis(150).toNanos());
        HttpBudget.run(
            () -> HttpBudget.run(() -> assertThat(HttpBudget.deadline(end())).isPositive()));
      } finally {
        org.springframework.transaction.support.TransactionSynchronizationManager.unbindResource(
            key);
      }
    } finally {
      server.stop(0);
    }
  }
}
