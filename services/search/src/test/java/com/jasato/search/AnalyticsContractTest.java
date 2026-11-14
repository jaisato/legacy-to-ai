package com.jasato.search;

import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

class AnalyticsContractTest {
  @Test
  void sharedV2CorpusIsStrictAndDoesNotReplaceSourceProjection() throws Exception {
    var json = new ObjectMapper();
    var corpus = json.readTree(Files.readString(Path.of("../../contracts/fixtures/event-v2.json")));
    for (var event : corpus.path("valid")) {
      var notification =
          Notification.parse(
              json,
              event.toString(),
              event.path("tenant_id").asText()
                  + ":"
                  + event.path("aggregate_type").asText()
                  + ":"
                  + event.path("aggregate_id").asText(),
              "legacy.events." + event.path("aggregate_type").asText());
      assertThat(notification.version()).isEqualTo(1);
      assertThat(notification.type()).isEqualTo(event.path("aggregate_type").asText());
    }
    for (var event : corpus.path("invalid")) {
      assertThatExceptionOfType(Exception.class)
          .as(event.toString())
          .isThrownBy(
              () ->
                  Notification.parse(
                      json,
                      event.toString(),
                      event.path("tenant_id").asText()
                          + ":"
                          + event.path("aggregate_type").asText()
                          + ":"
                          + event.path("aggregate_id").asText(),
                      "legacy.events." + event.path("aggregate_type").asText()));
    }
  }
}
