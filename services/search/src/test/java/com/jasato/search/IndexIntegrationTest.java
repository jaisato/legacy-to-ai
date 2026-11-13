package com.jasato.search;

import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
class IndexIntegrationTest {
  @Container
  static final PostgreSQLContainer<?> postgres =
      new PostgreSQLContainer<>(
          DockerImageName.parse(
                  "postgres:17-alpine@sha256:d3244e8ce3f165ee3c93d9c4a4b1d0fe48b3a89e2287b717fdcbbde92d405065")
              .asCompatibleSubstituteFor("postgres"));

  @Container
  static final GenericContainer<?> qdrant =
      new GenericContainer<>(
              DockerImageName.parse(
                  "qdrant/qdrant:v1.20.0@sha256:9bfc89f9914fc14876a88c05270685921a55b8877b254a98bcc1cc2f0a424cd2"))
          .withExposedPorts(6333)
          .waitingFor(
              org.testcontainers.containers.wait.strategy.Wait.forHttp("/readyz").forPort(6333));

  static final ObjectMapper json = new ObjectMapper();
  static final String TOKEN = UUID.randomUUID().toString();
  static HttpServer fixture;
  static JdbcTemplate admin;
  static final AtomicReference<Projection> projection = new AtomicReference<>();
  static final AtomicInteger sourceStatus = new AtomicInteger(200);
  static final AtomicInteger embeddingCalls = new AtomicInteger();
  static final AtomicInteger embeddingStatus = new AtomicInteger(200);
  static final AtomicInteger sourceCalls = new AtomicInteger();
  static final AtomicReference<String> model = new AtomicReference<>();
  static final AtomicReference<String> credential = new AtomicReference<>();
  JdbcTemplate db;
  TransactionTemplate tx;
  Inbox inbox;
  VectorIndex vectors;
  SourceClient source;
  EmbeddingModel embeddings;
  IndexWorker worker;
  RestClient qhttp;
  UUID tenant;
  UUID id;
  long offset;

  @BeforeAll
  static void fixtures() throws Exception {
    admin =
        new JdbcTemplate(
            new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));
    admin.execute("CREATE ROLE index_app LOGIN PASSWORD 'test-only-index-password'");
    Flyway.configure()
        .dataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())
        .load()
        .migrate();
    fixture = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    fixture.createContext(
        "/internal/v1/projections",
        exchange -> {
          sourceCalls.incrementAndGet();
          credential.set(exchange.getRequestHeaders().getFirst("Authorization"));
          byte[] body = json.writeValueAsBytes(projection.get());
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(sourceStatus.get(), body.length);
          exchange.getResponseBody().write(body);
          exchange.close();
        });
    fixture.createContext(
        "/api/embed",
        exchange -> {
          embeddingCalls.incrementAndGet();
          var request = json.readTree(exchange.getRequestBody());
          model.set(request.path("model").asText());
          byte[] body =
              json.writeValueAsBytes(
                  Map.of("model", "bge-m3:567m", "embeddings", List.of(vector())));
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(embeddingStatus.get(), body.length);
          exchange.getResponseBody().write(body);
          exchange.close();
        });
    fixture.start();
  }

  @AfterAll
  static void stopFixture() {
    fixture.stop(0);
  }

  @BeforeEach
  void setup() {
    admin.execute("TRUNCATE indexing.inbox,indexing.state");
    String qurl = "http://" + qdrant.getHost() + ":" + qdrant.getMappedPort(6333);
    qhttp = IndexConfig.http(5).baseUrl(qurl).build();
    qhttp.delete().uri("/collections/" + VectorIndex.COLLECTION).retrieve().toBodilessEntity();
    var ds =
        new DriverManagerDataSource(postgres.getJdbcUrl(), "index_app", "test-only-index-password");
    db = new JdbcTemplate(ds);
    tx = new IndexConfig().transactions(ds);
    inbox = new Inbox(db, tx, json);
    vectors = new VectorIndex(qurl, "");
    String url = "http://127.0.0.1:" + fixture.getAddress().getPort();
    source = new SourceClient(url, TOKEN);
    embeddings = new IndexConfig().embeddings(url, "bge-m3:567m");
    worker = new IndexWorker(db, tx, source, vectors, embeddings, true);
    tenant = UUID.randomUUID();
    id = UUID.randomUUID();
    offset = 0;
    projection.set(p(1, false));
    sourceStatus.set(200);
    embeddingCalls.set(0);
    embeddingStatus.set(200);
    sourceCalls.set(0);
  }

  static float[] vector() {
    float[] result = new float[1024];
    result[0] = 1;
    return result;
  }

  Projection p(long version, boolean deleted) {
    return new Projection(
        tenant, "product", id, version, deleted, null, "Synthetic monitor", "USB C display");
  }

  ConsumerRecord<String, String> event(String type, long version) throws Exception {
    return new ConsumerRecord<>(
        "legacy.events." + type,
        0,
        offset++,
        tenant + ":" + type + ":" + id,
        json.writeValueAsString(
            Map.of(
                "event_id",
                UUID.randomUUID(),
                "tenant_id",
                tenant,
                "aggregate_type",
                type,
                "aggregate_id",
                id,
                "aggregate_version",
                version,
                "event_type",
                type + ".updated",
                "schema_version",
                1,
                "occurred_at",
                Instant.now().toString())));
  }

  Map<String, Object> state() {
    return db.queryForMap(
        "SELECT * FROM indexing.state WHERE tenant_id=? AND aggregate_id=?", tenant, id);
  }

  void due() {
    admin.update("UPDATE indexing.state SET retry_at=now()");
  }

  @Test
  void durableReceiptDuplicateOutOfOrderAndDelete() throws Exception {
    var first = event("product", 1);
    inbox.receive(first);
    inbox.receive(first);
    assertThat(db.queryForObject("SELECT count(*) FROM indexing.inbox", Integer.class))
        .isEqualTo(1);
    assertThat(state().get("applied_version")).isEqualTo(0L);
    assertThat(worker.processOne()).isTrue();
    assertThat(worker.processOne()).isFalse();
    assertThat(state()).containsEntry("applied_version", 1L).containsEntry("status", "applied");
    assertThat(state().get("content_hash"))
        .isEqualTo(Hashes.sha256("Synthetic monitor\nUSB C display"));
    assertThat(embeddingCalls.get()).isEqualTo(1);
    assertThat(model.get()).isEqualTo("bge-m3:567m");
    assertThat(credential.get().equals("Bearer " + TOKEN)).isTrue();
    var future = p(3, false);
    projection.set(future);
    inbox.receive(event("product", 3));
    worker.processOne();
    inbox.receive(event("product", 2));
    assertThat(worker.processOne()).isFalse();
    assertThat(vectors.search(tenant, vector(), 10))
        .extracting(VectorIndex.Candidate::version)
        .containsExactly(3L);
    projection.set(p(4, true));
    inbox.receive(event("product", 4));
    worker.processOne();
    assertThat(state()).containsEntry("deleted", true).containsEntry("applied_version", 4L);
    assertThat(vectors.search(tenant, vector(), 10)).isEmpty();
    inbox.receive(first);
    assertThat(worker.processOne()).isFalse();
    assertThat(
            db.queryForObject(
                "SELECT count(*) FROM indexing.inbox WHERE status<>'done'", Integer.class))
        .isZero();
  }

  @Test
  void conflictingEventIdsAndInvalidPayloadAreDurablyQuarantined() throws Exception {
    var original = event("product", 1);
    inbox.receive(original);
    var changed = json.readTree(original.value());
    ((com.fasterxml.jackson.databind.node.ObjectNode) changed).put("aggregate_version", 2);
    inbox.receive(
        new ConsumerRecord<>(
            original.topic(), 0, offset++, original.key(), json.writeValueAsString(changed)));
    inbox.receive(
        new ConsumerRecord<>(original.topic(), 0, offset++, original.key(), "invalid-json"));
    // A different event at an already stored Kafka position cannot overwrite durable receipt.
    var reusedOffset = event("product", 9);
    inbox.receive(
        new ConsumerRecord<>(
            original.topic(), 0, original.offset(), original.key(), reusedOffset.value()));
    assertThat(state().get("desired_version")).isEqualTo(1L);
    assertThat(
            db.queryForList(
                "SELECT reason FROM indexing.inbox WHERE status='quarantined'", String.class))
        .containsExactlyInAnyOrder("event_id_collision", "invalid_contract");
    assertThat(db.queryForObject("SELECT count(*) FROM indexing.inbox", Integer.class))
        .isEqualTo(3);
  }

  @Test
  void customerAndMissingRowsBecomeTombstonesWithoutEmbedding() throws Exception {
    inbox.receive(event("customer", 2));
    worker.processOne();
    assertThat(state()).containsEntry("deleted", true).containsEntry("applied_version", 2L);
    assertThat(sourceCalls.get()).isZero();
    assertThat(embeddingCalls.get()).isZero();
    id = UUID.randomUUID();
    sourceStatus.set(404);
    inbox.receive(event("product", 7));
    worker.processOne();
    assertThat(state()).containsEntry("deleted", true).containsEntry("applied_version", 7L);
    assertThat(embeddingCalls.get()).isZero();
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"source", "embedding"})
  void transientDependencyOutageRetriesBeyondFiveFailuresWithoutNewEvent(String dependency)
      throws Exception {
    inbox.receive(event("product", 1));
    var dependencyStatus = dependency.equals("source") ? sourceStatus : embeddingStatus;
    dependencyStatus.set(503);
    for (int attempt = 1; attempt <= 7; attempt++) {
      due();
      assertThat(worker.processOne()).isTrue();
      assertThat(state())
          .containsEntry("status", "pending")
          .containsEntry("attempts", attempt)
          .containsEntry("applied_version", 0L)
          .containsEntry("last_error", "dependency_unavailable");
    }
    dependencyStatus.set(200);
    due();
    assertThat(worker.processOne()).isTrue();
    assertThat(state()).containsEntry("status", "applied").containsEntry("applied_version", 1L);
    assertThat(vectors.search(tenant, vector(), 10)).hasSize(1);
  }

  @Test
  void staleSourceQuarantinesThenNewVersionRecovers() throws Exception {
    inbox.receive(event("product", 2));
    for (int attempt = 1; attempt <= 5; attempt++) {
      due();
      assertThat(worker.processOne()).isTrue();
      assertThat(state().get("attempts")).isEqualTo(attempt);
    }
    assertThat(state())
        .containsEntry("status", "quarantined")
        .containsEntry("applied_version", 0L)
        .containsEntry("last_error", "invalid_projection");
    assertThat(worker.processOne()).isFalse();
    assertThat(embeddingCalls.get()).isZero();
    projection.set(p(3, false));
    inbox.receive(event("product", 3));
    worker.processOne();
    assertThat(state())
        .containsEntry("status", "applied")
        .containsEntry("attempts", 0)
        .containsEntry("applied_version", 3L);
  }

  @Test
  void mismatchedSourceIdentityAndOversizedContentNeverEmbed() throws Exception {
    inbox.receive(event("product", 1));
    for (Projection bad :
        List.of(
            new Projection(UUID.randomUUID(), "product", id, 1, false, null, "x", "x"),
            new Projection(tenant, "product", UUID.randomUUID(), 1, false, null, "x", "x"),
            new Projection(tenant, "order", id, 1, false, null, "x", "x"),
            new Projection(tenant, "product", id, 1, false, null, "x", "x".repeat(16001)))) {
      projection.set(bad);
      due();
      worker.processOne();
    }
    assertThat(state().get("applied_version")).isEqualTo(0L);
    assertThat(embeddingCalls.get()).isZero();
  }

  @Test
  void versionedIdsPreserveFutureWritesAndFilterTenants() {
    Projection one = p(1, false), two = p(2, false), three = p(3, false);
    vectors.upsert(one, vector());
    vectors.upsert(two, vector());
    vectors.upsert(three, vector());
    vectors.upsert(
        new Projection(UUID.randomUUID(), "product", id, 1, false, null, "other", "other"),
        vector());
    assertThat(VectorIndex.pointId(one))
        .isEqualTo(VectorIndex.pointId(p(1, false)))
        .isNotEqualTo(VectorIndex.pointId(two));
    assertThat(vectors.search(tenant, vector(), 10)).hasSize(3);
    vectors.deleteThrough(tenant, "product", id, 2, false);
    assertThat(vectors.search(tenant, vector(), 10))
        .extracting(VectorIndex.Candidate::version)
        .containsExactlyInAnyOrder(2L, 3L);
    vectors.deleteThrough(tenant, "product", id, 2, true);
    assertThat(vectors.search(tenant, vector(), 10))
        .extracting(VectorIndex.Candidate::version)
        .containsExactly(3L);
    UUID owner = UUID.randomUUID();
    UUID ownOrder = UUID.randomUUID();
    vectors.upsert(
        new Projection(tenant, "order", ownOrder, 1, false, owner, "order", "safe snapshot"),
        vector());
    vectors.upsert(
        new Projection(
            tenant,
            "order",
            UUID.randomUUID(),
            1,
            false,
            UUID.randomUUID(),
            "other",
            "safe snapshot"),
        vector());
    assertThat(vectors.search(tenant, vector(), 10, owner))
        .extracting(VectorIndex.Candidate::id)
        .containsExactlyInAnyOrder(id, ownOrder);
    assertThat(vectors.search(tenant, vector(), 10, UUID.randomUUID()))
        .extracting(VectorIndex.Candidate::id)
        .containsExactly(id);
    vectors.probe();
  }

  @Test
  void crashAfterQdrantBeforeAcknowledgementReplaysIdempotently() throws Exception {
    inbox.receive(event("product", 1));
    admin.execute(
        "CREATE FUNCTION indexing.fail_ack() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.applied_version > OLD.applied_version THEN RAISE EXCEPTION 'test crash after remote write'; END IF; RETURN NEW; END $$");
    admin.execute(
        "CREATE TRIGGER fail_ack BEFORE UPDATE ON indexing.state FOR EACH ROW EXECUTE FUNCTION indexing.fail_ack()");
    try {
      assertThatThrownBy(worker::processOne).isInstanceOf(RuntimeException.class);
      assertThat(state().get("applied_version")).isEqualTo(0L);
      assertThat(vectors.search(tenant, vector(), 10)).hasSize(1);
      assertThat(db.queryForObject("SELECT status FROM indexing.inbox", String.class))
          .isEqualTo("pending");
    } finally {
      admin.execute("DROP TRIGGER fail_ack ON indexing.state");
      admin.execute("DROP FUNCTION indexing.fail_ack()");
    }
    worker.processOne();
    assertThat(state().get("applied_version")).isEqualTo(1L);
    assertThat(vectors.search(tenant, vector(), 10)).hasSize(1);
    assertThat(embeddingCalls.get()).isEqualTo(2);
  }

  @Test
  void rejectsWrongCollectionAndInvalidVectors() {
    qhttp
        .put()
        .uri("/collections/" + VectorIndex.COLLECTION)
        .body(Map.of("vectors", Map.of("size", 3, "distance", "Cosine")))
        .retrieve()
        .toBodilessEntity();
    assertThatThrownBy(vectors::initialize).isInstanceOf(IllegalStateException.class);
    qhttp.delete().uri("/collections/" + VectorIndex.COLLECTION).retrieve().toBodilessEntity();
    qhttp
        .put()
        .uri("/collections/" + VectorIndex.COLLECTION)
        .body(Map.of("vectors", Map.of("size", 1024, "distance", "Dot")))
        .retrieve()
        .toBodilessEntity();
    assertThatThrownBy(vectors::initialize).isInstanceOf(IllegalStateException.class);
    qhttp.delete().uri("/collections/" + VectorIndex.COLLECTION).retrieve().toBodilessEntity();
    assertThatThrownBy(() -> vectors.upsert(p(1, false), new float[3]))
        .isInstanceOf(IllegalArgumentException.class);
    float[] invalid = vector();
    invalid[0] = Float.NaN;
    assertThatThrownBy(() -> vectors.search(tenant, invalid, 10))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SourceClient("http://localhost", "short"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new IndexConfig().embeddings("http://localhost", "unverified"))
        .isInstanceOf(IllegalArgumentException.class);
    new IndexWorker(db, tx, source, vectors, embeddings, false).scheduled();
    worker.scheduled();
  }
}
