package com.jasato.legacy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class FoundationTest extends DatabaseTestSupport {
  @Autowired TestRestTemplate http;
  @Autowired JdbcTemplate jdbc;

  @Test
  void servesUiAndDatabaseReadinessWithUnprivilegedRuntime() {
    assertThat(http.getForEntity("/", String.class).getBody()).contains("Legacy to AI");
    assertThat(
            http.getForEntity("/actuator/health/readiness", String.class).getStatusCode().value())
        .isEqualTo(200);
    assertThat(jdbc.queryForObject("SELECT current_user", String.class)).isEqualTo("legacy_app");
    assertThatThrownBy(() -> jdbc.execute("CREATE TABLE commerce.forbidden_runtime_ddl (id int)"))
        .isInstanceOf(DataAccessException.class);
    assertThatThrownBy(() -> jdbc.execute("ALTER TABLE commerce.users ADD COLUMN forbidden text"))
        .isInstanceOf(DataAccessException.class);
  }
}
