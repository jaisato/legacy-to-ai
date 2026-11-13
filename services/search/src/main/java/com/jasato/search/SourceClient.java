package com.jasato.search;

import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

@Component
@Profile("!migrate")
public class SourceClient {
  private final RestClient client;

  public SourceClient(
      @Value("${index.source-url}") String url, @Value("${index.service-token}") String token) {
    if (token.length() < 32)
      throw new IllegalArgumentException("Index service credential required");
    client =
        IndexConfig.http(5).baseUrl(url).defaultHeader("Authorization", "Bearer " + token).build();
  }

  public Projection get(UUID tenant, String type, UUID id) {
    try {
      return client
          .get()
          .uri("/internal/v1/projections/{tenant}/{type}/{id}", tenant, type, id)
          .retrieve()
          .body(Projection.class);
    } catch (HttpClientErrorException.NotFound absent) {
      return null;
    }
  }
}
