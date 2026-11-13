package com.jasato.search;

import static org.assertj.core.api.Assertions.*;

import com.zaxxer.hikari.HikariDataSource;
import java.net.SocketTimeoutException;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.TransactionSystemException;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

class DatabaseBoundsTest {
  @Test
  @Timeout(70)
  void productionSettingsBoundHeldLocksStatementsAndEstablishedSocketReads() {
    try (var pg =
        new PostgreSQLContainer<>(
            DockerImageName.parse(
                    "postgres:17-alpine@sha256:d3244e8ce3f165ee3c93d9c4a4b1d0fe48b3a89e2287b717fdcbbde92d405065")
                .asCompatibleSubstituteFor("postgres"))) {
      pg.start();
      new ApplicationContextRunner()
          .withInitializer(new ConfigDataApplicationContextInitializer())
          .withConfiguration(
              AutoConfigurations.of(
                  DataSourceAutoConfiguration.class, JdbcTemplateAutoConfiguration.class))
          .withPropertyValues(
              "spring.datasource.url=" + pg.getJdbcUrl(),
              "spring.datasource.username=" + pg.getUsername(),
              "spring.datasource.password=" + pg.getPassword())
          .run(
              context -> {
                assertThat(context).hasNotFailed();
                var ds = context.getBean(HikariDataSource.class);
                var db = context.getBean(JdbcTemplate.class);
                assertThat(db.getQueryTimeout()).isEqualTo(5);
                var tx = new IndexConfig().transactions(ds);
                assertThat(tx.getTimeout()).isEqualTo(45);
                db.execute("CREATE TABLE bounded(id integer PRIMARY KEY,value integer)");
                db.execute("INSERT INTO bounded VALUES(1,0)");
                db.execute("CREATE TABLE attempted(id integer PRIMARY KEY)");
                var testedBackend = new AtomicInteger();
                try (var held = ds.getConnection()) {
                  held.setAutoCommit(false);
                  held.createStatement().executeUpdate("UPDATE bounded SET value=1 WHERE id=1");
                  long started = System.nanoTime();
                  Throwable failure =
                      catchThrowable(
                          () ->
                              tx.executeWithoutResult(
                                  status -> {
                                    testedBackend.set(
                                        db.queryForObject(
                                            "SELECT pg_backend_pid()", Integer.class));
                                    assertThat(
                                            db.queryForObject(
                                                "SELECT current_setting('lock_timeout')",
                                                String.class))
                                        .isEqualTo("3s");
                                    assertThat(
                                            db.queryForObject(
                                                "SELECT current_setting('statement_timeout')",
                                                String.class))
                                        .isEqualTo("5s");
                                    db.update("INSERT INTO attempted VALUES(1)");
                                    db.update("UPDATE bounded SET value=2 WHERE id=1");
                                  }));
                  assertBoundedLockFailure(failure, Duration.ofNanos(System.nanoTime() - started));
                  held.rollback();
                }
                assertThat(db.queryForObject("SELECT value FROM bounded", Integer.class)).isZero();
                assertThat(db.queryForObject("SELECT count(*) FROM attempted", Integer.class))
                    .isZero();
                // Observe from a distinct physical connection, after releasing the original holder.
                var observerProperties = new Properties();
                observerProperties.setProperty("user", pg.getUsername());
                observerProperties.setProperty("password", pg.getPassword());
                observerProperties.setProperty("connectTimeout", "3");
                observerProperties.setProperty("socketTimeout", "10");
                try (var observer =
                    DriverManager.getConnection(pg.getJdbcUrl(), observerProperties)) {
                  observer.setAutoCommit(false);
                  try (var statement = observer.createStatement();
                      var rows =
                          statement.executeQuery(
                              "SELECT value FROM bounded WHERE id=1 FOR UPDATE NOWAIT")) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getInt(1)).isZero();
                  }
                  observer.rollback();
                  try (var statement =
                      observer.prepareStatement(
                          "SELECT count(*) FROM pg_stat_activity WHERE pid=? AND xact_start IS NOT NULL")) {
                    statement.setInt(1, testedBackend.get());
                    try (var rows = statement.executeQuery()) {
                      assertThat(rows.next()).isTrue();
                      assertThat(rows.getInt(1)).isZero();
                    }
                  }
                  observer.rollback();
                }
                long started = System.nanoTime();
                assertThatThrownBy(() -> db.execute("SELECT pg_sleep(20)"))
                    .isInstanceOf(DataAccessException.class);
                assertThat(Duration.ofNanos(System.nanoTime() - started))
                    .isLessThan(Duration.ofSeconds(9));
                // Disable server/query timers on this connection to isolate the driver's read
                // bound.
                // An established connection receives no reply for20s; socketTimeout must terminate
                // it.
                try (var connection = ds.getConnection();
                    var statement = connection.createStatement()) {
                  statement.execute("SET statement_timeout=0");
                  statement.setQueryTimeout(0);
                  started = System.nanoTime();
                  assertThatThrownBy(() -> statement.execute("SELECT pg_sleep(20)"))
                      .isInstanceOf(SQLException.class);
                  assertThat(Duration.ofNanos(System.nanoTime() - started))
                      .isBetween(Duration.ofSeconds(8), Duration.ofSeconds(15));
                }
              });
    }
  }

  private static void assertBoundedLockFailure(Throwable failure, Duration elapsed) {
    assertThat(failure).isNotNull();
    Throwable application =
        failure instanceof TransactionSystemException transaction
            ? transaction.getApplicationException()
            : failure;
    assertThat(application).isInstanceOf(DataAccessException.class);
    assertThat(application.getCause()).isInstanceOf(SQLException.class);
    var sql = (SQLException) application.getCause();
    Throwable root = sql;
    while (root.getCause() != null) root = root.getCause();
    if (root instanceof SocketTimeoutException) {
      // A disconnected connection can make rollback mask the original bounded read failure.
      assertThat(sql.getSQLState()).isEqualTo("08006");
      assertThat(elapsed).isBetween(Duration.ofSeconds(8), Duration.ofSeconds(15));
    } else {
      assertThat(failure).isInstanceOf(DataAccessException.class);
      assertThat(sql.getSQLState()).isEqualTo("55P03");
      assertThat(elapsed).isBetween(Duration.ofSeconds(2), Duration.ofSeconds(8));
    }
  }
}
