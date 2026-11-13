package com.jasato.search;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
class RecoveryKafkaTest {
  @Container
  static final PostgreSQLContainer<?> pg =
      new PostgreSQLContainer<>(
          DockerImageName.parse(
                  "postgres:17-alpine@sha256:d3244e8ce3f165ee3c93d9c4a4b1d0fe48b3a89e2287b717fdcbbde92d405065")
              .asCompatibleSubstituteFor("postgres"));

  @Container
  static final KafkaContainer kafka =
      new KafkaContainer(
          DockerImageName.parse(
                  "apache/kafka:4.1.1@sha256:0bc1bb2478f45b6cea78864df86acdc11e8df2c5172477819a4d12942cbe5d40")
              .asCompatibleSubstituteFor("apache/kafka"));

  static JdbcTemplate admin;
  static KafkaProducer<String, String> producer;
  static Admin broker;
  static final ObjectMapper json = new ObjectMapper();
  JdbcTemplate db;
  TransactionTemplate tx;
  Inbox inbox;
  RecoveryJobs jobs;
  RetainedNotification reader;
  UUID tenant, id;

  @BeforeAll
  static void start() throws Exception {
    admin =
        new JdbcTemplate(
            new DriverManagerDataSource(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword()));
    admin.execute("CREATE ROLE index_app LOGIN PASSWORD 'test-recovery'");
    Flyway.configure()
        .dataSource(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword())
        .load()
        .migrate();
    broker =
        Admin.create(
            Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()));
    broker
        .createTopics(
            List.of(
                new NewTopic("legacy.events.product", 1, (short) 1),
                new NewTopic("legacy.events.order", 1, (short) 1),
                new NewTopic("legacy.events.customer", 1, (short) 1)))
        .all()
        .get(10, TimeUnit.SECONDS);
    producer =
        new KafkaProducer<>(
            Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class));
  }

  @AfterAll
  static void stop() {
    producer.close();
    broker.close();
  }

  @BeforeEach
  void reset() {
    admin.execute(
        "TRUNCATE indexing.generation_state,indexing.inbox,indexing.state,indexing.event_admissions,indexing.recovery_jobs");
    var ds = new DriverManagerDataSource(pg.getJdbcUrl(), "index_app", "test-recovery");
    db = new JdbcTemplate(ds);
    tx = new IndexConfig().transactions(ds);
    inbox = new Inbox(db, tx, json);
    reader = new RetainedNotification(kafka.getBootstrapServers());
    jobs = new RecoveryJobs(db, tx, mock(Reconciliation.class), reader, json, true);
    tenant = UUID.randomUUID();
    id = UUID.randomUUID();
  }

  ConsumerRecord<String, String> send(UUID event, long version) throws Exception {
    String key = tenant + ":product:" + id;
    String body =
        json.writeValueAsString(
            Map.of(
                "event_id",
                event,
                "tenant_id",
                tenant,
                "aggregate_type",
                "product",
                "aggregate_id",
                id,
                "aggregate_version",
                version,
                "schema_version",
                1,
                "event_type",
                "product.updated",
                "occurred_at",
                Instant.now().toString()));
    return send(key, body);
  }

  ConsumerRecord<String, String> send(String key, String body) throws Exception {
    var metadata =
        producer
            .send(new ProducerRecord<>("legacy.events.product", 0, key, body))
            .get(10, TimeUnit.SECONDS);
    return new ConsumerRecord<>(
        metadata.topic(), metadata.partition(), metadata.offset(), key, body);
  }

  UUID historical(ConsumerRecord<String, String> record, String hash) {
    // Explicit historical rejection fixture: these bytes validate NOW, not a claim invalid bytes
    // heal.
    UUID receipt = UUID.randomUUID();
    db.update(
        "INSERT INTO indexing.inbox(event_id,event_hash,topic,partition_id,offset_id,status,reason) VALUES(?,?,?,?,?,'quarantined','historical_contract_rejection')",
        receipt,
        hash,
        record.topic(),
        record.partition(),
        record.offset());
    return receipt;
  }

  UUID replay(UUID receipt) {
    UUID request = UUID.randomUUID();
    jobs.submit(request, new RecoveryJobs.Request("notification", null, null, null, receipt));
    return request;
  }

  void due() {
    admin.update("UPDATE indexing.recovery_jobs SET retry_at=now()");
  }

  @Test
  void historicalReceiptAdmitsExactlyOnceWithoutOverwritingQuarantine() throws Exception {
    var record = send(UUID.randomUUID(), 1);
    UUID receipt = historical(record, Hashes.sha256(record.value()));
    UUID request = replay(receipt);
    inbox.receive(record);
    assertThat(db.queryForObject("SELECT count(*) FROM indexing.event_admissions", Integer.class))
        .isZero(); // unique receipt blocks ordinary path and rolls reservation back
    assertThat(jobs.processOne()).isTrue();
    assertThat(jobs.status(request))
        .containsEntry("status", "admitted")
        .containsEntry("outcome", "notification_admitted");
    assertThat(
            db.queryForObject(
                "SELECT status FROM indexing.inbox WHERE event_id=?", String.class, receipt))
        .isEqualTo("quarantined");
    assertThat(db.queryForObject("SELECT count(*) FROM indexing.event_admissions", Integer.class))
        .isEqualTo(1);
    inbox.receive(record);
    assertThat(db.queryForObject("SELECT count(*) FROM indexing.inbox", Integer.class))
        .isEqualTo(1);
    UUID again = replay(receipt);
    jobs.processOne();
    due();
    jobs.processOne();
    assertThat(jobs.status(again).get("outcome")).isEqualTo("already_admitted");
    admin.update(
        "UPDATE indexing.generation_state SET applied_version=desired_version,status='applied'");
    due();
    while (jobs.processOne()) {}
    assertThat(jobs.status(request).get("status")).isEqualTo("complete");
    assertThat(jobs.status(again).get("status")).isEqualTo("complete");
    var tp = new TopicPartition(record.topic(), 0);
    assertThat(
            broker
                .listConsumerGroupOffsets("legacy-vector-v1")
                .partitionsToOffsetAndMetadata()
                .get())
        .isEmpty();
  }

  @Test
  void strictInvalidHashMismatchCollisionAndExpiredAreTyped() throws Exception {
    var invalid = send("no-routing", "{\"email\":\"private@example.test\"}");
    inbox.receive(invalid);
    UUID receipt = db.queryForObject("SELECT event_id FROM indexing.inbox", UUID.class);
    UUID job = replay(receipt);
    jobs.processOne();
    assertThat(jobs.status(job).get("outcome")).isEqualTo("still_invalid");
    var valid = send(UUID.randomUUID(), 1);
    job = replay(historical(valid, "0".repeat(64)));
    jobs.processOne();
    assertThat(jobs.status(job).get("outcome")).isEqualTo("hash_mismatch");
    UUID event = UUID.randomUUID();
    var original = send(event, 1);
    inbox.receive(original);
    var conflict = send(event, 2);
    job = replay(historical(conflict, Hashes.sha256(conflict.value())));
    jobs.processOne();
    assertThat(jobs.status(job).get("outcome")).isEqualTo("event_id_collision");
    var old = send(UUID.randomUUID(), 3);
    receipt = historical(old, Hashes.sha256(old.value()));
    broker
        .deleteRecords(
            Map.of(
                new TopicPartition(old.topic(), 0), RecordsToDelete.beforeOffset(old.offset() + 1)))
        .all()
        .get(10, TimeUnit.SECONDS);
    job = replay(receipt);
    jobs.processOne();
    assertThat(jobs.status(job).get("outcome")).isEqualTo("expired");
    assertThat(db.queryForList("SELECT event_hash,reason FROM indexing.inbox").toString())
        .doesNotContain("private@example.test");
    assertThat(reader.read(old.topic(), 0, old.offset() + 100).outcome())
        .isEqualTo("offset_unavailable");
    assertThat(reader.read("other", 0, 0).outcome()).isEqualTo("invalid_location");
    assertThat(reader.read(old.topic(), -1, 0).outcome()).isEqualTo("invalid_location");
    assertThat(reader.read(old.topic(), 0, -1).outcome()).isEqualTo("invalid_location");
  }

  @Test
  void databaseRollbackAfterAdmissionCanResumeWithNoStoredPayload() throws Exception {
    var record = send(UUID.randomUUID(), 1);
    UUID request = replay(historical(record, Hashes.sha256(record.value())));
    admin.execute(
        "CREATE FUNCTION indexing.reject_recovery_ack() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.status='admitted' THEN RAISE EXCEPTION 'synthetic crash'; END IF; RETURN NEW; END $$");
    admin.execute(
        "CREATE TRIGGER reject_recovery_ack BEFORE UPDATE ON indexing.recovery_jobs FOR EACH ROW EXECUTE FUNCTION indexing.reject_recovery_ack()");
    try {
      assertThatThrownBy(jobs::processOne).isInstanceOf(RuntimeException.class);
      assertThat(jobs.status(request).get("status")).isEqualTo("pending");
      assertThat(db.queryForObject("SELECT count(*) FROM indexing.event_admissions", Integer.class))
          .isZero();
      assertThat(db.queryForObject("SELECT count(*) FROM indexing.state", Integer.class)).isZero();
    } finally {
      admin.execute("DROP TRIGGER reject_recovery_ack ON indexing.recovery_jobs");
      admin.execute("DROP FUNCTION indexing.reject_recovery_ack()");
    }
    new RecoveryJobs(db, tx, mock(Reconciliation.class), reader, json, true).processOne();
    assertThat(jobs.status(request).get("status")).isEqualTo("admitted");
  }

  @Test
  void concurrentLiveReceiverAndReplayDisagreeingEventIdsAreSerialized() throws Exception {
    UUID event = UUID.randomUUID();
    var live = send(event, 1);
    var replay = send(event, 2);
    UUID request = replay(historical(replay, Hashes.sha256(replay.value())));
    admin.execute(
        "CREATE FUNCTION indexing.hold_admission() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(7410299); RETURN NEW; END $$");
    admin.execute(
        "CREATE TRIGGER hold_admission AFTER INSERT ON indexing.event_admissions FOR EACH ROW EXECUTE FUNCTION indexing.hold_admission()");
    var pool = Executors.newFixedThreadPool(2);
    try (var lock =
        new DriverManagerDataSource(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword())
            .getConnection()) {
      lock.createStatement().execute("SELECT pg_advisory_lock(7410299)");
      var first = pool.submit(() -> inbox.receive(live));
      awaitLocks(1);
      var second = pool.submit(jobs::processOne);
      awaitLocks(2);
      lock.createStatement().execute("SELECT pg_advisory_unlock(7410299)");
      first.get(10, TimeUnit.SECONDS);
      second.get(10, TimeUnit.SECONDS);
      assertThat(jobs.status(request).get("outcome")).isEqualTo("event_id_collision");
      assertThat(db.queryForObject("SELECT desired_version FROM indexing.state", Long.class))
          .isEqualTo(1);
    } finally {
      pool.shutdownNow();
      admin.execute("DROP TRIGGER hold_admission ON indexing.event_admissions");
      admin.execute("DROP FUNCTION indexing.hold_admission()");
    }
  }

  void awaitLocks(int expected) throws Exception {
    long end = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    while (System.nanoTime() < end) {
      if (admin.queryForObject(
              "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'INSERT INTO indexing.event_admissions%'",
              Integer.class)
          >= expected) return;
      Thread.sleep(10);
    }
    throw new AssertionError("Expected admission lock waiters");
  }

  @Test
  void unavailableBrokerKeepsMetadataOnlyRequestRetryable() {
    UUID receipt = UUID.randomUUID();
    db.update(
        "INSERT INTO indexing.inbox(event_id,event_hash,topic,partition_id,offset_id,status,reason) VALUES(?,?,'legacy.events.product',0,0,'quarantined','invalid_contract')",
        receipt,
        "0".repeat(64));
    var unavailable = mock(RetainedNotification.class);
    when(unavailable.read(anyString(), anyInt(), anyLong()))
        .thenThrow(new IllegalStateException("synthetic unavailable"));
    var retrying = new RecoveryJobs(db, tx, mock(Reconciliation.class), unavailable, json, true);
    UUID job = UUID.randomUUID();
    retrying.submit(job, new RecoveryJobs.Request("notification", null, null, null, receipt));
    retrying.scheduled();
    assertThat(retrying.status(job))
        .containsEntry("status", "pending")
        .containsEntry("outcome", "dependency_retry")
        .containsEntry("attempts", 1);
    due();
    doReturn(new RetainedNotification.Result("dependency_retry", null))
        .when(unavailable)
        .read(anyString(), anyInt(), anyLong());
    retrying.processOne();
    assertThat(retrying.status(job)).containsEntry("attempts", 2);
  }

  @Test
  void upgradeSeedsOnlyAcceptedEventIdentityAndRuntimeCannotRewriteIt() {
    admin.execute("CREATE DATABASE recovery_upgrade");
    String url = pg.getJdbcUrl().replace("/test?", "/recovery_upgrade?");
    if (url.equals(pg.getJdbcUrl())) url = pg.getJdbcUrl().replace("/test", "/recovery_upgrade");
    var ds = new DriverManagerDataSource(url, pg.getUsername(), pg.getPassword());
    var upgraded = new JdbcTemplate(ds);
    try {
      Flyway.configure().dataSource(ds).target("3").load().migrate();
      UUID accepted = UUID.randomUUID();
      upgraded.update(
          "INSERT INTO indexing.inbox(event_id,event_hash,topic,partition_id,offset_id,tenant_id,aggregate_type,aggregate_id,aggregate_version,status) VALUES(?,?,'legacy.events.product',0,1,?,'product',?,1,'pending')",
          accepted,
          "1".repeat(64),
          tenant,
          id);
      upgraded.update(
          "INSERT INTO indexing.inbox(event_id,event_hash,topic,partition_id,offset_id,status) VALUES(?,?,'legacy.events.product',0,2,'quarantined')",
          UUID.randomUUID(),
          "2".repeat(64));
      Flyway.configure().dataSource(ds).load().migrate();
      assertThat(
              upgraded.queryForList("SELECT event_id FROM indexing.event_admissions", UUID.class))
          .containsExactly(accepted);
      assertThat(
              upgraded.queryForObject(
                  "SELECT has_table_privilege('index_app','indexing.event_admissions','UPDATE') OR has_table_privilege('index_app','indexing.event_admissions','DELETE')",
                  Boolean.class))
          .isFalse();
    } finally {
      admin.execute("DROP DATABASE recovery_upgrade WITH (FORCE)");
    }
  }
}
