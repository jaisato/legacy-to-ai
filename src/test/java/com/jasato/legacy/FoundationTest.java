package com.jasato.legacy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class FoundationTest extends DatabaseTestSupport {
  @LocalServerPort int port;
  @Autowired JdbcTemplate jdbc;

  @Test
  void servesUiAndDatabaseReadinessWithUnprivilegedRuntime() throws Exception {
    try (var client = HttpClient.newHttpClient()) {
      assertThat(get(client, "/").body()).contains("Legacy to AI");
      assertThat(get(client, "/actuator/health/readiness").statusCode()).isEqualTo(200);
    }
    assertThat(jdbc.queryForObject("SELECT current_user", String.class)).isEqualTo("legacy_app");
    assertThatThrownBy(() -> jdbc.execute("CREATE TABLE commerce.forbidden_runtime_ddl (id int)"))
        .isInstanceOf(DataAccessException.class);
    assertThatThrownBy(() -> jdbc.execute("ALTER TABLE commerce.users ADD COLUMN forbidden text"))
        .isInstanceOf(DataAccessException.class);
  }

  private HttpResponse<String> get(HttpClient client, String path)
      throws IOException, InterruptedException {
    var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path)).build();
    return client.send(request, HttpResponse.BodyHandlers.ofString());
  }
}
