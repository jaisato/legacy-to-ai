package com.jasato.legacy;

import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

class AnalyticsContractTest {
  @Test
  void sharedV2CorpusEnforcesTypedFactsAndRejectsPersonalFields() throws Exception {
    var json = new ObjectMapper();
    var schema =
        JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
            .getSchema(
                Files.readString(Path.of("contracts/event-v2.schema.json")),
                com.networknt.schema.SchemaValidatorsConfig.builder()
                    .formatAssertionsEnabled(true)
                    .build());
    var corpus = json.readTree(Files.readString(Path.of("contracts/fixtures/event-v2.json")));
    for (var event : corpus.path("valid"))
      assertThat(schema.validate(event)).as(event.toString()).isEmpty();
    for (var event : corpus.path("invalid"))
      assertThat(schema.validate(event)).as(event.toString()).isNotEmpty();
  }
}
