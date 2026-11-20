package com.jasato.search;

import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.ai.document.Document;
import org.springframework.ai.embedding.*;
import org.springframework.web.client.RestClient;

/**
 * Checks the actual manifest around each call; trusted local model server, not remote attestation.
 */
final class VerifiedEmbeddings implements EmbeddingModel {
  private final EmbeddingModel delegate;
  private final RestClient client;
  private final String url;
  private final io.micrometer.core.instrument.MeterRegistry meters;
  private final io.opentelemetry.api.OpenTelemetry telemetry;
  private final java.net.http.HttpClient documents =
      java.net.http.HttpClient.newBuilder().connectTimeout(java.time.Duration.ofSeconds(3)).build();
  private final com.fasterxml.jackson.databind.ObjectMapper json =
      new com.fasterxml.jackson.databind.ObjectMapper();

  static final class ContextTooLong extends RuntimeException {}

  VerifiedEmbeddings(EmbeddingModel delegate, String url) {
    this(delegate, url, null, null);
  }

  VerifiedEmbeddings(
      EmbeddingModel delegate,
      String url,
      io.micrometer.core.instrument.MeterRegistry meters,
      io.opentelemetry.api.OpenTelemetry telemetry) {
    this.meters = meters;
    this.telemetry = telemetry;
    this.delegate = delegate;
    this.url = url;
    this.client = IndexConfig.http(3).baseUrl(url).build();
  }

  // https://docs.ollama.com/api/tags : exact installed model digest, not just configured tag.
  void verify() {
    JsonNode response = client.get().uri("/api/tags").retrieve().body(JsonNode.class);
    if (response != null && response.path("models").isArray()) {
      for (var model : response.path("models"))
        if (model.path("name").asText().equals("bge-m3:567m")
            && model.path("digest").asText().equals(Generation.DIGEST)) return;
    }
    throw new PermanentIndexException("Actual model manifest mismatch");
  }

  public EmbeddingResponse call(EmbeddingRequest request) {
    verify();
    var result = observe("query", () -> delegate.call(request));
    verify();
    for (var embedding : result.getResults()) VectorIndex.validateVector(embedding.getOutput());
    return result;
  }

  /**
   * Whole-response deadline, including headers/body. JDK Future cancellation bounds slow streams.
   * https://docs.oracle.com/en/java/javase/21/docs/api/java.net.http/java/net/http/HttpClient.html
   */
  private JsonNode documentCall(String path, String body, long deadline) {
    long callDeadline =
        Math.min(
            deadline,
            System.nanoTime()
                + java.time.Duration.ofSeconds(path.equals("/api/tags") ? 3 : 20).toNanos());
    long remaining = callDeadline - System.nanoTime();
    if (remaining <= 0) throw new IllegalStateException("Document embedding deadline exhausted");
    var builder =
        java.net.http.HttpRequest.newBuilder(java.net.URI.create(url + path))
            .timeout(java.time.Duration.ofNanos(remaining));
    if (body != null)
      builder
          .header("Content-Type", "application/json")
          .POST(java.net.http.HttpRequest.BodyPublishers.ofString(body));
    var future = documents.sendAsync(builder.build(), response -> HttpBudget.body());
    try {
      var response =
          future.get(
              Math.max(1, callDeadline - System.nanoTime()),
              java.util.concurrent.TimeUnit.NANOSECONDS);
      JsonNode parsed = json.readTree(response.body());
      if (path.equals("/api/embed")
          && response.statusCode() == 400
          && parsed != null
          && parsed.isObject()
          && parsed.path("error").isTextual()
          && parsed.path("error").asText().equals("the input length exceeds the context length"))
        throw new ContextTooLong();
      if (response.statusCode() != 200 || parsed == null || !parsed.isObject())
        throw new IllegalStateException(
            "Embedding HTTP/response failure: " + response.statusCode());
      return parsed;
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Embedding interrupted", interrupted);
    } catch (java.util.concurrent.ExecutionException
        | java.util.concurrent.TimeoutException
        | java.io.IOException failure) {
      throw new IllegalStateException("Document embedding unavailable", failure);
    } finally {
      future.cancel(true);
    }
  }

  private void verify(long deadline) {
    var response = documentCall("/api/tags", null, deadline);
    if (!response.path("models").isArray())
      throw new PermanentIndexException("Invalid model manifest response");
    for (var model : response.path("models"))
      if (model.path("name").asText().equals("bge-m3:567m")
          && model.path("digest").asText().equals(Generation.DIGEST)) return;
    throw new PermanentIndexException("Actual model manifest mismatch");
  }

  float[] embedDocument(String content, long deadline) {
    verify(deadline);
    JsonNode result;
    try {
      result =
          observeDocument(
              "/api/embed",
              json.writeValueAsString(
                  java.util.Map.of(
                      "model",
                      "bge-m3:567m",
                      "input",
                      content,
                      "truncate",
                      false,
                      "options",
                      java.util.Map.of("num_ctx", 8192))),
              deadline);
    } catch (ContextTooLong tooLong) {
      verify(deadline);
      throw tooLong;
    } catch (com.fasterxml.jackson.core.JsonProcessingException impossible) {
      throw new IllegalStateException(impossible);
    }
    verify(deadline);
    var vectors = result.path("embeddings");
    if (!vectors.isArray()
        || vectors.size() != 1
        || !vectors.get(0).isArray()
        || vectors.get(0).size() != 1024)
      throw new IllegalStateException("Invalid document embedding response");
    float[] vector = new float[1024];
    for (int i = 0; i < vector.length; i++) {
      if (!vectors.get(0).get(i).isNumber())
        throw new IllegalStateException("Invalid vector number");
      vector[i] = vectors.get(0).get(i).floatValue();
    }
    VectorIndex.validateVector(vector);
    return vector;
  }

  private JsonNode observeDocument(String path, String body, long deadline) {
    return observe("document", () -> documentCall(path, body, deadline));
  }

  private <T> T observe(String operation, java.util.function.Supplier<T> request) {
    var context = io.opentelemetry.context.Context.current();
    long started = System.nanoTime();
    try {
      return TraceContext.call(telemetry, context, "legacy.embedding", request);
    } finally {
      if (meters != null)
        meters
            .timer("legacy.embedding", "operation", operation)
            .record(System.nanoTime() - started, java.util.concurrent.TimeUnit.NANOSECONDS);
    }
  }

  public float[] embed(Document document) {
    return embed(document.getText());
  }
}
