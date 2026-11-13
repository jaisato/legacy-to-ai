package com.jasato.legacy;

import java.sql.DriverManager;
import java.util.UUID;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

abstract class DatabaseTestSupport {
  static final String APP_PASSWORD = UUID.randomUUID().toString();
  static final String MIGRATION_PASSWORD = UUID.randomUUID().toString();
  static final PostgreSQLContainer<?> DB =
      new PostgreSQLContainer<>(
          DockerImageName.parse(
                  "postgres:17-alpine@sha256:d3244e8ce3f165ee3c93d9c4a4b1d0fe48b3a89e2287b717fdcbbde92d405065")
              .asCompatibleSubstituteFor("postgres"));

  static {
    DB.start();
    try (var connection =
            DriverManager.getConnection(DB.getJdbcUrl(), DB.getUsername(), DB.getPassword());
        var statement = connection.createStatement()) {
      statement.execute("CREATE ROLE legacy_app LOGIN PASSWORD '" + APP_PASSWORD + "'");
      statement.execute("CREATE ROLE legacy_migrator LOGIN PASSWORD '" + MIGRATION_PASSWORD + "'");
      statement.execute("GRANT CREATE ON DATABASE " + DB.getDatabaseName() + " TO legacy_migrator");
      statement.execute("GRANT CREATE ON SCHEMA public TO legacy_migrator");
    } catch (Exception exception) {
      throw new ExceptionInInitializerError(exception);
    }
  }

  @DynamicPropertySource
  static void database(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", DB::getJdbcUrl);
    registry.add("spring.datasource.username", () -> "legacy_app");
    registry.add("spring.datasource.password", () -> APP_PASSWORD);
    registry.add("spring.flyway.enabled", () -> "true");
    registry.add("spring.flyway.url", DB::getJdbcUrl);
    registry.add("spring.flyway.user", () -> "legacy_migrator");
    registry.add("spring.flyway.password", () -> MIGRATION_PASSWORD);
  }
}
