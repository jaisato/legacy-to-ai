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
  static final AtomicReference<Runnable> sourceHook = new AtomicReference<>(() -> {});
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
          sourceHook.get().run();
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
    admin.execute(
        "TRUNCATE indexing.event_admissions,indexing.recovery_jobs,indexing.inbox,indexing.state,indexing.repairs,indexing.reconcile_runs");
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
    sourceHook.set(() -> {});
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

  Reconciliation reconciliation() {
    return new Reconciliation(db, tx, source, vectors, worker, json, true);
  }

  UUID enqueue(UUID run, Projection p) {
    UUID job = UUID.randomUUID();
    db.update(
        "INSERT INTO indexing.repairs(id,run_id,tenant_id,aggregate_type,aggregate_id,source_version) VALUES(?,?,?,?,?,?)",
        job,
        run,
        p.tenantId(),
        p.type(),
        p.id(),
        p.version());
    return job;
  }

  void enqueuePoint(UUID run, Object point) {
    db.update(
        "INSERT INTO indexing.repairs(id,run_id,point_id) VALUES(?,?,?)",
        UUID.randomUUID(),
        run,
        json.valueToTree(point).toString());
  }

  @Test
  void physicallyLostAndCorruptedPointsRepairWithoutInboxReplay() throws Exception {
    inbox.receive(event("product", 1));
    worker.processOne();
    var reconcile = reconciliation();
    UUID run = reconcile.start();
    assertThat(reconcile.start()).isEqualTo(run);
    vectors.deletePoint(json.valueToTree(VectorIndex.pointId(p(1, false)).toString()));
    enqueue(run, p(1, false));
    assertThat(reconcile.repairOne()).isTrue();
    assertThat(vectors.search(tenant, vector(), 10)).hasSize(1);
    assertThat(embeddingCalls.get()).isEqualTo(2);
    enqueue(run, p(1, false));
    reconcile.repairOne();
    assertThat(embeddingCalls.get()).isEqualTo(2);
    qhttp
        .post()
        .uri("/collections/" + VectorIndex.COLLECTION + "/points/payload?wait=true")
        .body(
            Map.of(
                "points",
                List.of(VectorIndex.pointId(p(1, false))),
                "payload",
                Map.of("content_hash", "corrupted")))
        .retrieve()
        .toBodilessEntity();
    enqueue(run, p(1, false));
    reconcile.repairOne();
    assertThat(embeddingCalls.get()).isEqualTo(3);
    assertThat(vectors.matches(p(1, false), Hashes.sha256("Synthetic monitor\nUSB C display")))
        .isTrue();
    assertThat(reconcile.repairOne()).isFalse();
    assertThat(reconcile.status(run).get("repairs")).isNotNull();
    assertThatThrownBy(() -> reconcile.status(UUID.randomUUID()))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
  }

  @Test
  void physicalStaleOrphanMalformedFutureAndLateDeletedPoints() throws Exception {
    var reconcile = reconciliation();
    UUID run = reconcile.start();
    projection.set(p(3, false));
    vectors.upsert(p(1, false), vector());
    vectors.upsert(p(3, false), vector());
    vectors.upsert(p(4, false), vector());
    enqueuePoint(run, VectorIndex.pointId(p(1, false)).toString());
    reconcile.repairOne();
    assertThat(vectors.search(tenant, vector(), 10))
        .extracting(VectorIndex.Candidate::version)
        .containsExactlyInAnyOrder(3L, 4L);
    enqueuePoint(run, VectorIndex.pointId(p(4, false)).toString());
    reconcile.repairOne();
    assertThat(vectors.search(tenant, vector(), 10)).hasSize(2);
    UUID extra = UUID.randomUUID();
    qhttp
        .put()
        .uri("/collections/" + VectorIndex.COLLECTION + "/points?wait=true")
        .body(
            Map.of(
                "points",
                List.of(
                    Map.of(
                        "id",
                        extra,
                        "vector",
                        vector(),
                        "payload",
                        Map.of("arbitrary", "never persist this value")))))
        .retrieve()
        .toBodilessEntity();
    enqueuePoint(run, extra.toString());
    reconcile.repairOne();
    assertThat(vectors.point(json.valueToTree(extra.toString()))).isNull();
    sourceStatus.set(503);
    enqueuePoint(run, VectorIndex.pointId(p(3, false)).toString());
    reconcile.repairOne();
    assertThat(vectors.point(json.valueToTree(VectorIndex.pointId(p(3, false)).toString())))
        .isNotNull();
    sourceStatus.set(404);
    admin.update("UPDATE indexing.repairs SET retry_at=now()");
    reconcile.repairOne();
    assertThat(vectors.point(json.valueToTree(VectorIndex.pointId(p(3, false)).toString())))
        .isNull();
    sourceStatus.set(200);
    projection.set(p(5, true));
    inbox.receive(event("product", 5));
    worker.processOne();
    vectors.upsert(
        p(1, false), vector()); // request admitted before deletion completes remotely late
    enqueuePoint(run, VectorIndex.pointId(p(1, false)).toString());
    reconcile.repairOne();
    assertThat(vectors.search(tenant, vector(), 10)).isEmpty();
    assertThat(state()).containsEntry("applied_version", 5L).containsEntry("deleted", true);
    enqueuePoint(run, extra.toString());
    reconcile.repairOne();
    assertThat(reconcile.repairOne()).isFalse();
  }

  @Test
  void repairFailureRollsBackAcknowledgementAndDoesNotLoseQueue() throws Exception {
    var reconcile = reconciliation();
    UUID run = reconcile.start();
    enqueue(run, p(1, false));
    embeddingStatus.set(503);
    reconcile.repairOne();
    assertThat(db.queryForObject("SELECT status FROM indexing.repairs", String.class))
        .isEqualTo("pending");
    assertThat(db.queryForObject("SELECT attempts FROM indexing.repairs", Integer.class))
        .isEqualTo(1);
    embeddingStatus.set(200);
    admin.update("UPDATE indexing.repairs SET retry_at=now()");
    var restarted = reconciliation();
    restarted.repairOne();
    assertThat(state().get("applied_version")).isEqualTo(1L);
    assertThat(db.queryForObject("SELECT status FROM indexing.repairs", String.class))
        .isEqualTo("done");
  }

  @Test
  void inventoryCursorAndPhysicalScanResumeDurably() throws Exception {
    var runId = new AtomicReference<UUID>();
    var cursors = new ArrayList<Long>();
    fixture.createContext(
        "/internal/v1/inventory",
        exchange -> {
          UUID run =
              UUID.fromString(
                  exchange.getRequestURI().getPath().substring("/internal/v1/inventory/".length()));
          runId.set(run);
          Map<String, Object> body = Map.of();
          if (exchange.getRequestMethod().equals("GET")) {
            long after = Long.parseLong(exchange.getRequestURI().getQuery().split("[=&]")[1]);
            cursors.add(after);
            body =
                Map.of(
                    "item_count",
                    1,
                    "run_id",
                    run,
                    "items",
                    after == 0
                        ? List.of(
                            Map.of(
                                "position",
                                1,
                                "tenant_id",
                                tenant,
                                "aggregate_type",
                                "product",
                                "aggregate_id",
                                id,
                                "aggregate_version",
                                1))
                        : List.of());
          }
          byte[] bytes = json.writeValueAsBytes(body);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          exchange.getResponseBody().write(bytes);
          exchange.close();
        });
    try {
      var first = reconciliation();
      assertThat(first.advance()).isFalse();
      UUID run = first.start();
      first.advance();
      assertThat(first.status(run).get("inventory_cursor")).isEqualTo(1L);
      var restarted = reconciliation();
      restarted.advance();
      assertThat(cursors).containsExactly(0L, 1L);
      assertThat(restarted.status(run).get("phase")).isEqualTo("physical");
      restarted.repairOne();
      restarted.advance();
      assertThat(restarted.status(run).get("phase")).isEqualTo("draining");
      restarted.advance();
      assertThat(restarted.status(run).get("phase")).isEqualTo("draining");
      restarted.repairOne();
      restarted.advance();
      assertThat(restarted.status(run).get("phase")).isEqualTo("complete");
      assertThat(restarted.advance()).isFalse();
    } finally {
      fixture.removeContext("/internal/v1/inventory");
    }
  }

  @Test
  void corruptedIdentityMetadataIsDetectedAndRepaired() throws Exception {
    inbox.receive(event("product", 1));
    worker.processOne();
    var reconcile = reconciliation();
    UUID run = reconcile.start();
    var corrupt =
        Map.of(
            "tenant_id",
            UUID.randomUUID().toString(),
            "aggregate_type",
            "order",
            "aggregate_id",
            UUID.randomUUID().toString(),
            "aggregate_version",
            9,
            "model_revision",
            "wrong",
            "template_revision",
            "v0",
            "owner_id",
            "wrong");
    for (var entry : corrupt.entrySet()) {
      qhttp
          .post()
          .uri("/collections/" + VectorIndex.COLLECTION + "/points/payload?wait=true")
          .body(
              Map.of(
                  "points",
                  List.of(VectorIndex.pointId(p(1, false))),
                  "payload",
                  Map.of(entry.getKey(), entry.getValue())))
          .retrieve()
          .toBodilessEntity();
      enqueue(run, p(1, false));
      reconcile.repairOne();
      assertThat(vectors.matches(p(1, false), Hashes.sha256("Synthetic monitor\nUSB C display")))
          .isTrue();
    }
  }

  @Test
  void physicalPaginationRetainsOpaqueNumericCursorAndRestart() {
    vectors.initialize();
    var points = new ArrayList<Map<String, Object>>();
    for (int i = 1; i <= 101; i++)
      points.add(Map.of("id", i, "vector", vector(), "payload", Map.of("bad", "metadata")));
    qhttp
        .put()
        .uri("/collections/" + VectorIndex.COLLECTION + "/points?wait=true")
        .body(Map.of("points", points))
        .retrieve()
        .toBodilessEntity();
    var reconcile = reconciliation();
    UUID run = reconcile.start();
    admin.update("UPDATE indexing.reconcile_runs SET phase='physical' WHERE id=?", run);
    reconcile.advance();
    assertThat(reconcile.status(run).get("phase")).isEqualTo("physical");
    assertThat(reconcile.status(run).get("point_cursor")).isNotNull();
    var restarted = reconciliation();
    restarted.advance();
    assertThat(restarted.status(run).get("phase")).isEqualTo("draining");
    while (restarted.repairOne()) {}
    restarted.advance();
    assertThat(restarted.status(run).get("phase")).isEqualTo("complete");
    assertThat(vectors.scroll(null).path("points")).isEmpty();
  }

  @Test
  void twoWorkersAndRepairSerializeSameAggregateAndPreserveNewestDelete() throws Exception {
    inbox.receive(event("product", 1));
    var reconcile = reconciliation();
    UUID run = reconcile.start();
    enqueue(run, p(1, false));
    var pool = java.util.concurrent.Executors.newFixedThreadPool(3);
    try {
      var second = new IndexWorker(db, tx, source, vectors, embeddings, true);
      var tasks =
          List.<java.util.concurrent.Callable<Boolean>>of(
              worker::processOne, second::processOne, reconcile::repairOne);
      for (var result : pool.invokeAll(tasks))
        result.get(20, java.util.concurrent.TimeUnit.SECONDS);
      assertThat(state().get("applied_version")).isEqualTo(1L);
      assertThat(vectors.search(tenant, vector(), 10)).hasSize(1);
      projection.set(p(2, true));
      inbox.receive(event("product", 2));
      enqueue(run, p(1, false));
      for (var result : pool.invokeAll(tasks))
        result.get(20, java.util.concurrent.TimeUnit.SECONDS);
      assertThat(state()).containsEntry("applied_version", 2L).containsEntry("deleted", true);
      assertThat(vectors.search(tenant, vector(), 10)).isEmpty();
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void emptySuccessNeverDeletesAndRepairRemainsPending() {
    vectors.upsert(p(1, false), vector());
    var reconcile = reconciliation();
    UUID run = reconcile.start();
    enqueuePoint(run, VectorIndex.pointId(p(1, false)).toString());
    for (int status : List.of(204, 200)) {
      sourceStatus.set(status);
      projection.set(null);
      admin.update("UPDATE indexing.repairs SET retry_at=now()");
      reconcile.repairOne();
      assertThat(vectors.point(json.valueToTree(VectorIndex.pointId(p(1, false)).toString())))
          .isNotNull();
      assertThat(db.queryForObject("SELECT status FROM indexing.repairs", String.class))
          .isEqualTo("pending");
    }
    assertThat(db.queryForObject("SELECT attempts FROM indexing.repairs", Integer.class))
        .isEqualTo(2);
  }

  @Test
  void invalidInventoryPagesRollbackCursorAndExpiredSnapshotsAreExplicit() throws Exception {
    var response = new AtomicReference<Object>();
    var status = new AtomicInteger(200);
    fixture.createContext(
        "/internal/v1/inventory",
        exchange -> {
          byte[] body = json.writeValueAsBytes(response.get());
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(status.get(), body.length);
          exchange.getResponseBody().write(body);
          exchange.close();
        });
    try {
      var reconcile = reconciliation();
      UUID run = reconcile.start();
      Map<String, Object> item =
          Map.of(
              "position",
              1,
              "tenant_id",
              tenant,
              "aggregate_type",
              "product",
              "aggregate_id",
              id,
              "aggregate_version",
              1);
      var invalids = new ArrayList<Object>();
      invalids.add(null);
      invalids.add(Map.of());
      invalids.add(Map.of("run_id", run, "items", List.of(), "item_count", -1));
      invalids.add(Map.of("run_id", run, "items", List.of(), "item_count", 100001));
      invalids.add(Map.of("run_id", UUID.randomUUID(), "items", List.of(), "item_count", 0));
      invalids.add(Map.of("run_id", run, "items", Map.of(), "item_count", 0));
      invalids.add(
          Map.of("run_id", run, "items", Collections.nCopies(101, item), "item_count", 101));
      invalids.add(Map.of("run_id", run, "items", List.of(), "item_count", 1));
      for (var change :
          List.of(
              Map.of("position", 2),
              Map.of("aggregate_version", 0),
              Map.of("aggregate_type", "unknown"))) {
        var bad = new HashMap<String, Object>(item);
        bad.putAll(change);
        invalids.add(Map.of("run_id", run, "item_count", 1, "items", List.of(bad)));
      }
      for (var invalid : invalids) {
        response.set(invalid);
        assertThatThrownBy(reconcile::advance).isInstanceOf(RuntimeException.class);
        assertThat(reconcile.status(run).get("inventory_cursor")).isEqualTo(0L);
        assertThat(db.queryForObject("SELECT count(*) FROM indexing.repairs", Integer.class))
            .isZero();
      }
      response.set(Map.of());
      reconcile.scheduled();
      assertThat(reconcile.status(run).get("last_error"))
          .isEqualTo("dependency_or_contract_failure");
      admin.update("UPDATE indexing.reconcile_runs SET retry_at=now()");
      status.set(410);
      reconcile.advance();
      assertThat(reconcile.status(run).get("phase")).isEqualTo("expired");
      new Reconciliation(db, tx, source, vectors, worker, json, false).scheduled();
    } finally {
      fixture.removeContext("/internal/v1/inventory");
    }
  }

  @Test
  void auditAndRepairCapacityFailExplicitly() throws Exception {
    admin.update(
        "INSERT INTO indexing.reconcile_runs(id,phase) SELECT gen_random_uuid(),'complete' FROM generate_series(1,10000)");
    assertThatThrownBy(() -> reconciliation().start())
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    admin.execute("TRUNCATE indexing.repairs,indexing.reconcile_runs");
    var reconcile = reconciliation();
    UUID run = reconcile.start();
    admin.update("UPDATE indexing.reconcile_runs SET phase='physical' WHERE id=?", run);
    vectors.upsert(p(1, false), vector());
    admin.update(
        "INSERT INTO indexing.repairs(id,run_id,point_id,status) SELECT gen_random_uuid(),?,'1','done' FROM generate_series(1,200000)",
        run);
    reconcile.advance();
    assertThat(reconcile.status(run).get("phase")).isEqualTo("capacity_exceeded");
    assertThat(reconcile.status(run).get("last_error")).isEqualTo("repair_capacity_exceeded");
  }

  @Test
  void heldRepairSerializesConcurrentNewerDeleteAndSecondWorker() throws Exception {
    var reconcile = reconciliation();
    UUID run = reconcile.start();
    enqueue(run, p(1, false));
    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    var first = new AtomicBoolean(true);
    sourceHook.set(
        () -> {
          if (first.getAndSet(false)) {
            entered.countDown();
            try {
              if (!release.await(4, java.util.concurrent.TimeUnit.SECONDS))
                throw new IllegalStateException("test latch timed out");
            } catch (InterruptedException e) {
              throw new RuntimeException(e);
            }
          }
        });
    var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
    try {
      var repair = pool.submit(reconcile::repairOne);
      assertThat(entered.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      var second = new IndexWorker(db, tx, source, vectors, embeddings, true);
      assertThat(second.processOne()).isFalse();
      projection.set(p(2, true));
      var event = event("product", 2);
      var receipt = pool.submit(() -> inbox.receive(event));
      long deadline = System.nanoTime() + java.time.Duration.ofSeconds(2).toNanos();
      int blocked = 0;
      while (System.nanoTime() < deadline) {
        blocked =
            admin.queryForObject(
                "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'INSERT INTO indexing.state%'",
                Integer.class);
        if (blocked > 0) break;
        Thread.sleep(10);
      }
      assertThat(blocked).isPositive();
      release.countDown();
      assertThat(repair.get(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      receipt.get(10, java.util.concurrent.TimeUnit.SECONDS);
      assertThat(second.processOne()).isTrue();
      assertThat(state()).containsEntry("applied_version", 2L).containsEntry("deleted", true);
      assertThat(vectors.search(tenant, vector(), 10)).isEmpty();
      vectors.upsert(p(1, false), vector());
      enqueuePoint(run, VectorIndex.pointId(p(1, false)).toString());
      reconcile.repairOne();
      assertThat(vectors.search(tenant, vector(), 10)).isEmpty();
    } finally {
      release.countDown();
      sourceHook.set(() -> {});
      pool.shutdownNow();
    }
  }

  @Test
  void malformedMutationAcknowledgementsRetainDurableRepair() throws Exception {
    var response = new AtomicReference<>("{}");
    var upstream = java.net.http.HttpClient.newHttpClient();
    String qurl = "http://" + qdrant.getHost() + ":" + qdrant.getMappedPort(6333);
    fixture.createContext(
        "/qproxy",
        exchange -> {
          String path = exchange.getRequestURI().toString().substring("/qproxy".length());
          byte[] requestBody = exchange.getRequestBody().readAllBytes();
          try {
            var request =
                java.net.http.HttpRequest.newBuilder(java.net.URI.create(qurl + path))
                    .header("Content-Type", "application/json")
                    .method(
                        exchange.getRequestMethod(),
                        java.net.http.HttpRequest.BodyPublishers.ofByteArray(requestBody))
                    .build();
            var original =
                upstream.send(request, java.net.http.HttpResponse.BodyHandlers.ofByteArray());
            boolean mutation =
                exchange.getRequestMethod().equals("PUT") && path.contains("/points?")
                    || path.contains("/points/delete?");
            byte[] body =
                mutation
                    ? response.get().getBytes(java.nio.charset.StandardCharsets.UTF_8)
                    : original.body();
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(original.statusCode(), body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            exchange.close();
          }
        });
    try {
      var proxy =
          new VectorIndex("http://127.0.0.1:" + fixture.getAddress().getPort() + "/qproxy", "");
      var proxiedWorker = new IndexWorker(db, tx, source, proxy, embeddings, true);
      var reconcile = new Reconciliation(db, tx, source, proxy, proxiedWorker, json, true);
      UUID run = reconcile.start();
      enqueue(run, p(1, false));
      for (String bad :
          List.of(
              "",
              "{}",
              "{\"status\":\"error\",\"result\":{\"status\":\"completed\"}}",
              "{\"status\":\"ok\",\"result\":{\"status\":\"acknowledged\",\"operation_id\":1}}",
              "{\"status\":\"ok\",\"result\":{\"status\":\"completed\",\"operation_id\":\"bad\"}}",
              "{\"status\":\"ok\",\"result\":{\"status\":\"completed\",\"operation_id\":-1}}",
              "{\"status\":\"ok\",\"result\":{\"status\":\"completed\",\"operation_id\":18446744073709551616}}")) {
        response.set(bad);
        admin.update("UPDATE indexing.repairs SET retry_at=now()");
        reconcile.repairOne();
        assertThat(db.queryForObject("SELECT status FROM indexing.repairs", String.class))
            .isEqualTo("pending");
        assertThatThrownBy(() -> proxy.upsert(p(1, false), vector()))
            .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> proxy.deleteThrough(tenant, "product", id, 0, true))
            .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> proxy.deletePoint(json.valueToTree(UUID.randomUUID().toString())))
            .isInstanceOf(RuntimeException.class);
      }
      for (String valid :
          List.of(
              "{\"status\":\"ok\",\"result\":{\"status\":\"completed\"}}",
              "{\"status\":\"ok\",\"result\":{\"status\":\"completed\",\"operation_id\":null}}")) {
        response.set(valid);
        proxy.deletePoint(json.valueToTree(UUID.randomUUID().toString()));
      }
      admin.update("UPDATE indexing.repairs SET retry_at=now()");
      reconcile.repairOne();
      assertThat(db.queryForObject("SELECT status FROM indexing.repairs", String.class))
          .isEqualTo("done");
    } finally {
      fixture.removeContext("/qproxy");
    }
  }

  RecoveryJobs recovery(Reconciliation reconcile) {
    return new RecoveryJobs(db, tx, reconcile, new RetainedNotification("127.0.0.1:1"), json, true);
  }

  void recoveryDue() {
    admin.update("UPDATE indexing.recovery_jobs SET retry_at=now()");
  }

  void inventoryFixture() {
    fixture.createContext(
        "/internal/v1/inventory",
        exchange -> {
          UUID run =
              UUID.fromString(
                  exchange.getRequestURI().getPath().substring("/internal/v1/inventory/".length()));
          Map<String, Object> response = Map.of();
          if (exchange.getRequestMethod().equals("GET")) {
            long after = Long.parseLong(exchange.getRequestURI().getQuery().split("[=&]")[1]);
            var items =
                after < 2
                    ? List.of(
                        Map.of(
                            "position",
                            after + 1,
                            "tenant_id",
                            tenant,
                            "aggregate_type",
                            after == 0 ? "product" : "customer",
                            "aggregate_id",
                            id,
                            "aggregate_version",
                            1))
                    : List.of();
            response = Map.of("run_id", run, "item_count", 2, "items", items);
          }
          byte[] body = json.writeValueAsBytes(response);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          exchange.getResponseBody().write(body);
          exchange.close();
        });
  }

  void finishBackfill(RecoveryJobs jobs, Reconciliation reconcile, UUID request) {
    for (int i = 0; i < 30 && !jobs.status(request).get("status").equals("complete"); i++) {
      recoveryDue();
      jobs.processOne();
      reconcile.advance();
      while (reconcile.repairOne()) {}
    }
    assertThat(jobs.status(request))
        .containsEntry("status", "complete")
        .containsEntry("outcome", "backfill_complete");
  }

  @Test
  void forceBackfillRepairsIntactMetadataWrongVectorAndEmptyQdrantWithoutKafka() {
    inventoryFixture();
    try {
      float[] wrong = new float[1024];
      wrong[1] = 1;
      vectors.upsert(p(1, false), wrong);
      assertThat(vectors.matches(p(1, false), Hashes.sha256("Synthetic monitor\nUSB C display")))
          .isTrue();
      var reconcile = reconciliation();
      var jobs = recovery(reconcile);
      UUID request = UUID.randomUUID();
      var spec = new RecoveryJobs.Request("backfill", null, null, null, null);
      jobs.submit(request, spec);
      jobs.submit(request, spec);
      jobs.processOne();
      reconcile.advance();
      assertThat(db.queryForObject("SELECT force_embeddings FROM indexing.repairs", Boolean.class))
          .isTrue();
      var restarted = recovery(reconciliation());
      finishBackfill(restarted, reconciliation(), request);
      assertThat(embeddingCalls.get()).isEqualTo(1);
      assertThat(
              vectors
                  .point(json.valueToTree(VectorIndex.pointId(p(1, false)).toString()))
                  .path("vector")
                  .get(0)
                  .asDouble())
          .isEqualTo(1);
      vectors.deletePoint(json.valueToTree(VectorIndex.pointId(p(1, false)).toString()));
      request = UUID.randomUUID();
      jobs.submit(request, spec);
      finishBackfill(jobs, reconcile, request);
      assertThat(vectors.search(tenant, vector(), 10)).hasSize(1);
      assertThat(embeddingCalls.get()).isEqualTo(2);
      assertThat(db.queryForObject("SELECT count(*) FROM indexing.inbox", Integer.class)).isZero();
    } finally {
      fixture.removeContext("/internal/v1/inventory");
    }
  }

  @Test
  void backfillSnapshotDoesNotRegressNewerDeleteOrTombstoneHistory() throws Exception {
    inventoryFixture();
    try {
      var reconcile = reconciliation();
      var jobs = recovery(reconcile);
      UUID request = UUID.randomUUID();
      jobs.submit(request, new RecoveryJobs.Request("backfill", null, null, null, null));
      jobs.processOne();
      reconcile.advance();
      projection.set(p(2, true));
      inbox.receive(event("product", 2));
      worker.processOne();
      vectors.upsert(p(1, false), vector());
      finishBackfill(jobs, reconcile, request);
      assertThat(
              db.queryForMap(
                  "SELECT * FROM indexing.state WHERE tenant_id=? AND aggregate_type='product' AND aggregate_id=?",
                  tenant,
                  id))
          .containsEntry("applied_version", 2L)
          .containsEntry("desired_version", 2L)
          .containsEntry("deleted", true);
      assertThat(vectors.search(tenant, vector(), 10)).isEmpty();
    } finally {
      fixture.removeContext("/internal/v1/inventory");
    }
  }

  @Test
  void projectionRetryDistinguishesAdmissionStillInvalidAndCurrentDelete() throws Exception {
    inbox.receive(event("product", 2));
    for (int i = 0; i < 5; i++) {
      due();
      worker.processOne();
    }
    assertThat(state().get("status")).isEqualTo("quarantined");
    var jobs = recovery(reconciliation());
    UUID request = UUID.randomUUID();
    var spec = new RecoveryJobs.Request("projection", tenant, "product", id, null);
    jobs.submit(request, spec);
    jobs.processOne();
    assertThat(jobs.status(request).get("status")).isEqualTo("admitted");
    jobs.processOne();
    for (int i = 0; i < 5; i++) {
      due();
      worker.processOne();
    }
    recoveryDue();
    jobs.processOne();
    assertThat(jobs.status(request).get("outcome")).isEqualTo("projection_quarantined_again");
    request = UUID.randomUUID();
    projection.set(p(3, true));
    jobs.submit(request, spec);
    jobs.processOne();
    worker.processOne();
    jobs.processOne();
    assertThat(jobs.status(request).get("status")).isEqualTo("complete");
    assertThat(state()).containsEntry("applied_version", 3L).containsEntry("deleted", true);
    request = UUID.randomUUID();
    jobs.submit(request, spec);
    jobs.processOne();
    assertThat(jobs.status(request).get("outcome")).isEqualTo("already_current");
    request = UUID.randomUUID();
    jobs.submit(
        request,
        new RecoveryJobs.Request("projection", tenant, "product", UUID.randomUUID(), null));
    jobs.processOne();
    assertThat(jobs.status(request).get("outcome")).isEqualTo("projection_not_found");
    request = UUID.randomUUID();
    jobs.submit(
        request, new RecoveryJobs.Request("notification", null, null, null, UUID.randomUUID()));
    jobs.processOne();
    assertThat(jobs.status(request).get("outcome")).isEqualTo("quarantine_not_found");
  }

  @Test
  void recoveryBoundsIdempotenceAndNestedConflictOutcomesPersist() {
    var reconcile = reconciliation();
    var jobs = recovery(reconcile);
    var backfill = new RecoveryJobs.Request("backfill", null, null, null, null);
    UUID ordinary = reconcile.start();
    jobs.submit(ordinary, backfill);
    jobs.processOne();
    assertThat(jobs.status(ordinary))
        .containsEntry("status", "failed")
        .containsEntry("outcome", "request_conflict");
    UUID waiting = UUID.randomUUID();
    jobs.submit(waiting, backfill);
    jobs.processOne();
    assertThat(jobs.status(waiting).get("outcome")).isEqualTo("waiting_for_inventory");
    assertThatThrownBy(
            () ->
                jobs.submit(
                    waiting,
                    new RecoveryJobs.Request("notification", null, null, null, UUID.randomUUID())))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    admin.update("UPDATE indexing.reconcile_runs SET phase='complete'");
    recoveryDue();
    jobs.processOne();
    assertThat(jobs.status(waiting).get("status")).isEqualTo("admitted");
    assertThat(reconcile.startBackfill(waiting)).isEqualTo("started");
    admin.update("UPDATE indexing.reconcile_runs SET phase='expired' WHERE id=?", waiting);
    jobs.processOne();
    assertThat(jobs.status(waiting))
        .containsEntry("status", "failed")
        .containsEntry("outcome", "expired");
    admin.update(
        "INSERT INTO indexing.reconcile_runs(id,phase) SELECT gen_random_uuid(),'complete' FROM generate_series(1,9998)");
    UUID capped = UUID.randomUUID();
    jobs.submit(capped, backfill);
    jobs.processOne();
    assertThat(jobs.status(capped))
        .containsEntry("status", "failed")
        .containsEntry("outcome", "capacity_exceeded");
    admin.update(
        "INSERT INTO indexing.recovery_jobs(id,request_hash,kind,status) SELECT gen_random_uuid(),repeat('0',64),'backfill','complete' FROM generate_series(1,9997)");
    assertThatThrownBy(() -> jobs.submit(UUID.randomUUID(), backfill))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    assertThatThrownBy(() -> jobs.status(UUID.randomUUID()))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    assertThat(jobs.processOne()).isFalse();
    new RecoveryJobs(db, tx, reconcile, new RetainedNotification("127.0.0.1:1"), json, false)
        .scheduled();
  }
}
