package com.jasato.legacy;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.assertj.core.api.Assertions.assertThat;
@Testcontainers
@SpringBootTest(webEnvironment=SpringBootTest.WebEnvironment.RANDOM_PORT)
class FoundationTest {
 @Container static final PostgreSQLContainer<?> db = new PostgreSQLContainer<>(DockerImageName.parse("postgres:17-alpine@sha256:d3244e8ce3f165ee3c93d9c4a4b1d0fe48b3a89e2287b717fdcbbde92d405065").asCompatibleSubstituteFor("postgres"));
 @DynamicPropertySource static void database(DynamicPropertyRegistry r) {
 r.add("spring.datasource.url",db::getJdbcUrl);r.add("spring.datasource.username",db::getUsername);r.add("spring.datasource.password",db::getPassword);
 }
 @Autowired TestRestTemplate http;
 @Autowired JdbcTemplate jdbc;
 @Test void servesUiAndDatabaseReadiness() {
 assertThat(http.getForEntity("/",String.class).getBody()).contains("Legacy to AI");
 assertThat(http.getForEntity("/actuator/health/readiness",String.class).getStatusCode().value()).isEqualTo(200);
 assertThat(jdbc.queryForObject("SELECT count(*) FROM information_schema.schemata WHERE schema_name='commerce'",Integer.class)).isEqualTo(1);
 }
}
