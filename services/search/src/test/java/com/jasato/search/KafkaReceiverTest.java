package com.jasato.search;

import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

class KafkaReceiverTest {
  @Test
  @Timeout(120)
  void receiptsSurviveReplayAndDatabaseFailureNeverAcknowledges() throws Exception {
    try (var pg =
            new PostgreSQLContainer<>(
                DockerImageName.parse(
                        "postgres:17-alpine@sha256:d3244e8ce3f165ee3c93d9c4a4b1d0fe48b3a89e2287b717fdcbbde92d405065")
                    .asCompatibleSubstituteFor("postgres"));
        var kafka =
            new KafkaContainer(
                DockerImageName.parse(
                        "apache/kafka:4.1.1@sha256:0bc1bb2478f45b6cea78864df86acdc11e8df2c5172477819a4d12942cbe5d40")
                    .asCompatibleSubstituteFor("apache/kafka"))) {
      pg.start();
      kafka.start();
      var ds = new DriverManagerDataSource(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
      var db = new JdbcTemplate(ds);
      db.execute("CREATE ROLE index_app");
      Flyway.configure().dataSource(ds).load().migrate();
      var inbox = new Inbox(db, new IndexConfig().transactions(ds), new ObjectMapper());
      var receiver = new KafkaReceiver(inbox, kafka.getBootstrapServers());
      try (var admin =
              Admin.create(
                  Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()));
          var producer =
              new KafkaProducer<String, String>(
                  Map.of(
                      ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                      kafka.getBootstrapServers(),
                      ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                      StringSerializer.class,
                      ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                      StringSerializer.class))) {
        admin
            .createTopics(
                List.of(
                    new NewTopic("legacy.events.product", 1, (short) 1),
                    new NewTopic("legacy.events.order", 1, (short) 1),
                    new NewTopic("legacy.events.customer", 1, (short) 1)))
            .all()
            .get(20, TimeUnit.SECONDS);
        UUID tenant = UUID.randomUUID(), id = UUID.randomUUID();
        String key = tenant + ":product:" + id;
        String event =
            "{\"event_id\":\""
                + UUID.randomUUID()
                + "\",\"tenant_id\":\""
                + tenant
                + "\",\"aggregate_type\":\"product\",\"aggregate_id\":\""
                + id
                + "\",\"aggregate_version\":1,\"schema_version\":1,\"event_type\":\"product.created\",\"occurred_at\":\"2026-11-13T00:00:00Z\"}";
        producer
            .send(new ProducerRecord<>("legacy.events.product", key, event))
            .get(10, TimeUnit.SECONDS);
        receiver.start();
        receiver.start();
        await(() -> db.queryForObject("SELECT count(*) FROM indexing.inbox", Integer.class) == 1);
        var partition = new TopicPartition("legacy.events.product", 0);
        await(() -> offset(admin, partition) == 1);
        db.update("UPDATE indexing.generation_control SET gated=true");
        var newer = new ObjectMapper().readTree(event);
        ((com.fasterxml.jackson.databind.node.ObjectNode) newer)
            .put("event_id", UUID.randomUUID().toString());
        ((com.fasterxml.jackson.databind.node.ObjectNode) newer).put("aggregate_version", 2);
        producer
            .send(new ProducerRecord<>("legacy.events.product", key, newer.toString()))
            .get(10, TimeUnit.SECONDS);
        Thread.sleep(1800);
        assertThat(offset(admin, partition)).isEqualTo(1);
        assertThat(db.queryForObject("SELECT count(*) FROM indexing.inbox", Integer.class))
            .isEqualTo(1);
        db.update("UPDATE indexing.generation_control SET gated=false");
        await(() -> offset(admin, partition) == 2);
        assertThat(receiver.isRunning()).isTrue();
        assertThat(receiver.isConnected()).isTrue();
        receiver.stop();
        assertThat(receiver.isRunning()).isFalse();
        admin
            .alterConsumerGroupOffsets(
                "legacy-vector-v1",
                Map.of(partition, new org.apache.kafka.clients.consumer.OffsetAndMetadata(0)))
            .all()
            .get(10, TimeUnit.SECONDS);
        receiver.start();
        await(() -> offset(admin, partition) == 2);
        assertThat(db.queryForObject("SELECT count(*) FROM indexing.inbox", Integer.class))
            .isEqualTo(2);
        // Fail receipt persistence. Retry must retain this broker offset across consumer
        // recreation.
        db.execute("ALTER TABLE indexing.inbox RENAME TO inbox_offline");
        producer
            .send(new ProducerRecord<>("legacy.events.product", key, "invalid"))
            .get(10, TimeUnit.SECONDS);
        Thread.sleep(1800);
        assertThat(offset(admin, partition)).isEqualTo(2);
        db.execute("ALTER TABLE indexing.inbox_offline RENAME TO inbox");
        await(() -> offset(admin, partition) == 3);
        assertThat(
                db.queryForObject(
                    "SELECT count(*) FROM indexing.inbox WHERE status='quarantined'",
                    Integer.class))
            .isEqualTo(1);
      } finally {
        receiver.stop();
      }
    }
  }

  static long offset(Admin admin, TopicPartition partition) {
    try {
      var value =
          admin
              .listConsumerGroupOffsets("legacy-vector-v1")
              .partitionsToOffsetAndMetadata()
              .get(2, TimeUnit.SECONDS)
              .get(partition);
      return value == null ? 0 : value.offset();
    } catch (Exception unavailable) {
      return -1;
    }
  }

  static void await(java.util.function.BooleanSupplier condition) throws Exception {
    long until = System.nanoTime() + Duration.ofSeconds(35).toNanos();
    while (System.nanoTime() < until) {
      if (condition.getAsBoolean()) return;
      Thread.sleep(100);
    }
    assertThat(condition.getAsBoolean()).isTrue();
  }
}
