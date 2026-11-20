package com.jasato.search;

import javax.sql.DataSource;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.ai.ollama.OllamaEmbeddingModel;
import org.springframework.ai.ollama.api.OllamaApi;
import org.springframework.ai.ollama.api.OllamaEmbeddingOptions;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.*;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.client.RestClient;

@Configuration
public class IndexConfig {
  public static RestClient.Builder http(int seconds) {
    return RestClient.builder()
        .requestFactory(new HttpBudget(seconds))
        .configureMessageConverters(
            converters ->
                converters
                    .registerDefaults()
                    .withJsonConverter(new MappingJackson2HttpMessageConverter()));
  }

  @Bean
  TransactionTemplate transactions(DataSource ds) {
    var template = new TransactionTemplate(new DataSourceTransactionManager(ds));
    template.setTimeout(45);
    return template;
  }

  // Preserve the reviewed context and truncation policy on the wire.
  static RestClient.Builder embeddingHttp(int seconds) {
    return http(seconds)
        .requestInterceptor(
            (request, body, execution) -> {
              if (request.getMethod() != org.springframework.http.HttpMethod.POST
                  || !request.getURI().getPath().equals("/api/embed"))
                return execution.execute(request, body);
              var json = new com.fasterxml.jackson.databind.ObjectMapper();
              if (!(json.readTree(body)
                  instanceof com.fasterxml.jackson.databind.node.ObjectNode payload))
                throw new java.io.IOException("Invalid embedding request shape");
              var current = payload.get("options");
              if (current != null && !current.isObject())
                throw new java.io.IOException("Invalid embedding options shape");
              var options =
                  current == null
                      ? payload.putObject("options")
                      : (com.fasterxml.jackson.databind.node.ObjectNode) current;
              options.put("num_ctx", 8192);
              payload.put("truncate", false);
              byte[] pinned = json.writeValueAsBytes(payload);
              request.getHeaders().setContentLength(pinned.length);
              return execution.execute(request, pinned);
            });
  }

  @org.springframework.beans.factory.annotation.Autowired(required = false)
  private io.micrometer.core.instrument.MeterRegistry meters;

  @org.springframework.beans.factory.annotation.Autowired(required = false)
  private io.opentelemetry.api.OpenTelemetry telemetry;

  @Bean
  @Profile("!migrate")
  EmbeddingModel embeddings(
      @Value("${index.ollama-url}") String url, @Value("${index.model}") String model) {
    if (!model.equals("bge-m3:567m"))
      throw new IllegalArgumentException("Unverified embedding model");
    return new VerifiedEmbeddings(
        OllamaEmbeddingModel.builder()
            .ollamaApi(
                OllamaApi.builder().baseUrl(url).restClientBuilder(embeddingHttp(20)).build())
            .options(OllamaEmbeddingOptions.builder().model(model).truncate(false).build())
            .build(),
        url,
        meters,
        telemetry);
  }
}
