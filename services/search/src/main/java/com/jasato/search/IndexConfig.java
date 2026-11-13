package com.jasato.search;

import java.time.Duration;
import javax.sql.DataSource;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.ai.ollama.OllamaEmbeddingModel;
import org.springframework.ai.ollama.api.OllamaApi;
import org.springframework.ai.ollama.api.OllamaEmbeddingOptions;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.*;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.client.RestClient;

@Configuration
public class IndexConfig {
  public static RestClient.Builder http(int seconds) {
    var factory = new SimpleClientHttpRequestFactory();
    factory.setConnectTimeout(Duration.ofSeconds(3));
    factory.setReadTimeout(Duration.ofSeconds(seconds));
    return RestClient.builder().requestFactory(factory);
  }

  @Bean
  TransactionTemplate transactions(DataSource ds) {
    var template = new TransactionTemplate(new DataSourceTransactionManager(ds));
    template.setTimeout(45);
    return template;
  }

  // Versioned 1.1 API:
  // github.com/spring-projects/spring-ai/blob/1.1.x/models/spring-ai-ollama/src/main/java/org/springframework/ai/ollama/OllamaEmbeddingModel.java
  @Bean
  @Profile("!migrate")
  EmbeddingModel embeddings(
      @Value("${index.ollama-url}") String url, @Value("${index.model}") String model) {
    if (!model.equals("bge-m3:567m"))
      throw new IllegalArgumentException("Unverified embedding model");
    return new VerifiedEmbeddings(
        OllamaEmbeddingModel.builder()
            .ollamaApi(OllamaApi.builder().baseUrl(url).restClientBuilder(http(20)).build())
            .defaultOptions(OllamaEmbeddingOptions.builder().model(model).truncate(false).build())
            .build(),
        url);
  }
}
