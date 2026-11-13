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

  VerifiedEmbeddings(EmbeddingModel delegate, String url) {
    this.delegate = delegate;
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
    var result = delegate.call(request);
    verify();
    for (var embedding : result.getResults()) VectorIndex.validateVector(embedding.getOutput());
    return result;
  }

  public float[] embed(Document document) {
    return embed(document.getText());
  }
}
