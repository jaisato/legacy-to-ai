package com.jasato.search;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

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
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
class IndexIntegrationTest {
  @Container
  static final PostgreSQLContainer postgres =
      new PostgreSQLContainer(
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
  static final AtomicInteger acceptedLength = new AtomicInteger(Integer.MAX_VALUE);
  static final AtomicReference<String> lastDocument = new AtomicReference<>();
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
          String input =
              request.path("input").isTextual()
                  ? request.path("input").asText()
                  : request.path("input").get(0).asText();
          lastDocument.set(input);
          int status = embeddingStatus.get();
          if (input.length() > acceptedLength.get()) {
            status = 400;
            body =
                json.writeValueAsBytes(
                    Map.of("error", "the input length exceeds the context length"));
          }
          exchange.sendResponseHeaders(status, body.length);
          exchange.getResponseBody().write(body);
          exchange.close();
        });
    fixture.createContext(
        "/api/tags",
        exchange -> {
          byte[] body =
              json.writeValueAsBytes(
                  Map.of(
                      "models",
                      List.of(Map.of("name", "bge-m3:567m", "digest", Generation.DIGEST))));
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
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
        "TRUNCATE indexing.receipt_ack_cursor,indexing.generation_state,indexing.generation_operations,indexing.generation_intents,indexing.generation_control,indexing.generations,indexing.event_admissions,indexing.recovery_jobs,indexing.inbox,indexing.state,indexing.repairs,indexing.reconcile_runs");
    admin.update(
        "INSERT INTO indexing.generations(id,collection,model_revision,dimensions,distance,template_revision,query_revision,legacy_ids,lifecycle,collection_ready) VALUES(?,?,?,1024,'Cosine','v1','raw-v1',true,'active',true)",
        Generation.LEGACY_ID,
        VectorIndex.COLLECTION,
        VectorIndex.MODEL);
    admin.update(
        "INSERT INTO indexing.generation_control(active_id) VALUES(?)", Generation.LEGACY_ID);
    admin.update(
        "INSERT INTO indexing.receipt_ack_cursor(active_generation_id) VALUES(?)",
        Generation.LEGACY_ID);
    String qurl = "http://" + qdrant.getHost() + ":" + qdrant.getMappedPort(6333);
    qhttp = IndexConfig.http(5).baseUrl(qurl).build();
    for (var collection :
        qhttp
            .get()
            .uri("/collections")
            .retrieve()
            .body(com.fasterxml.jackson.databind.JsonNode.class)
            .path("result")
            .path("collections")) {
      String name = collection.path("name").asText();
      if (name.startsWith("legacy_gen_"))
        qhttp.delete().uri("/collections/" + name).retrieve().toBodilessEntity();
    }
    qhttp.delete().uri("/collections/" + VectorIndex.COLLECTION).retrieve().toBodilessEntity();
    var ds =
        new DriverManagerDataSource(postgres.getJdbcUrl(), "index_app", "test-only-index-password");
    db = new JdbcTemplate(ds);
    tx = new IndexConfig().transactions(ds);
    inbox = new Inbox(db, tx, json);
    vectors = new VectorIndex(qurl, "");
    vectors.setup(Generation.LEGACY);
    admin.update("UPDATE indexing.generations SET collection_ready=true");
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
    acceptedLength.set(Integer.MAX_VALUE);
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
    admin.update("UPDATE indexing.generation_state SET retry_at=now()");
  }

  @Test
  void visibilityUsesActiveGenerationAndTenantScope() throws Exception {
    vectors.switchAlias(null, Generation.LEGACY);
    var controller = new VisibilityController(generations(vectors), db, TOKEN);
    assertThat(controller.status("Bearer " + TOKEN, tenant, "product", id).get("status"))
        .isEqualTo("not_observed");
    inbox.receive(event("product", 1));
    assertThat(controller.status("Bearer " + TOKEN, tenant, "product", id).get("status"))
        .isEqualTo("pending");
    worker.processOne();
    assertThat(controller.status("Bearer " + TOKEN, tenant, "product", id).get("applied_version"))
        .isEqualTo(1L);
    assertThat(controller.status("Bearer " + TOKEN, UUID.randomUUID(), "product", id).get("status"))
        .isEqualTo("not_observed");
    assertThatThrownBy(() -> controller.status("Bearer bad", tenant, "product", id))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    assertThatThrownBy(() -> controller.status("Bearer " + TOKEN, tenant, "customer", id))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    assertThat(controller.unavailable(new IllegalStateException()).getStatusCode().value())
        .isEqualTo(503);
    assertThat(
            controller
                .unavailable(
                    new org.springframework.web.server.ResponseStatusException(
                        org.springframework.http.HttpStatus.BAD_REQUEST))
                .getStatusCode()
                .value())
        .isEqualTo(400);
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
    qhttp.delete().uri("/collections/" + VectorIndex.COLLECTION).retrieve().toBodilessEntity();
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

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(
      strings = {
        "tenant_id",
        "aggregate_type",
        "aggregate_id",
        "aggregate_version",
        "model_revision",
        "template_revision",
        "owner_id"
      })
  void corruptedIdentityMetadataIsDetectedAndRepaired(String field) throws Exception {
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
    for (int round = 0; round < 3; round++) {
      qhttp
          .post()
          .uri("/collections/" + VectorIndex.COLLECTION + "/points/payload?wait=true")
          .body(
              Map.of(
                  "points",
                  List.of(VectorIndex.pointId(p(1, false))),
                  "payload",
                  Map.of(field, corrupt.get(field))))
          .retrieve()
          .toBodilessEntity();
      UUID job = enqueue(run, p(1, false));
      reconcile.repairOne();
      assertThat(vectors.matches(p(1, false), Hashes.sha256("Synthetic monitor\nUSB C display")))
          .as(
              "field=%s round=%s job=%s audit=%s actualPayload=%s states=%s",
              field,
              round,
              job,
              db.queryForMap(
                  "SELECT status,last_error,attempts FROM indexing.repairs WHERE id=?", job),
              vectors
                  .point(
                      new com.fasterxml.jackson.databind.node.TextNode(
                          VectorIndex.pointId(p(1, false)).toString()))
                  .path("payload"),
              db.queryForList(
                  "SELECT generation_id,status,desired_version,applied_version,last_error FROM indexing.generation_state"))
          .isTrue();
    }
  }

  @Test
  void physicalPaginationRetainsOpaqueNumericCursorAndRestart() {
    long startedNanos = System.nanoTime(), startedMillis = System.currentTimeMillis();
    var tracedVectors = spy(vectors);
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
    var reconcile = new Reconciliation(db, tx, source, tracedVectors, worker, json, true);
    UUID run = reconcile.start();
    admin.update("UPDATE indexing.reconcile_runs SET phase='physical' WHERE id=?", run);
    reconcile.advance();
    assertThat(reconcile.status(run).get("phase")).isEqualTo("physical");
    assertThat(reconcile.status(run).get("point_cursor")).isNotNull();
    var restarted = new Reconciliation(db, tx, source, tracedVectors, worker, json, true);
    restarted.advance();
    assertThat(restarted.status(run).get("phase")).isEqualTo("draining");
    while (restarted.repairOne()) {}
    restarted.advance();
    var telemetry =
        Map.of(
            "wallElapsedMs", System.currentTimeMillis() - startedMillis,
            "monotonicElapsedMs",
                java.time.Duration.ofNanos(System.nanoTime() - startedNanos).toMillis(),
            "databaseClock", db.queryForMap("SELECT now(),clock_timestamp()"),
            "control", db.queryForList("SELECT * FROM indexing.generation_control"),
            "dispatches",
                mockingDetails(tracedVectors).getInvocations().stream()
                    .collect(
                        java.util.stream.Collectors.groupingBy(
                            i -> i.getMethod().getName(), java.util.stream.Collectors.counting())),
            "jobCounts",
                db.queryForList(
                    "SELECT status,count(*) FROM indexing.repairs WHERE run_id=? GROUP BY status",
                    run));
    System.out.println("physical-pagination telemetry: " + telemetry);
    assertThat(restarted.status(run).get("phase"))
        .as(
            "run=%s telemetry=%s pending=%s",
            restarted.status(run),
            telemetry,
            db.queryForList(
                "SELECT point_id,status,attempts,last_error,retry_at FROM indexing.repairs WHERE run_id=? AND status<>'done'",
                run))
        .isEqualTo("complete");
    assertThat(vectors.scroll(null).path("points")).isEmpty();
  }

  @Test
  void workerSkipsLockedOldestEntityAndAppliesAnother() throws Exception {
    UUID oldest = id;
    inbox.receive(event("product", 1));
    admin.update("UPDATE indexing.generation_state SET retry_at=now()-interval '1 minute'");
    id = UUID.randomUUID();
    inbox.receive(event("customer", 1));

    try (var other = java.util.concurrent.Executors.newSingleThreadExecutor()) {
      tx.executeWithoutResult(
          ignored -> {
            db.queryForMap(
                "SELECT * FROM indexing.state WHERE tenant_id=? AND aggregate_id=? FOR UPDATE",
                tenant,
                oldest);
            assertThatCode(
                    () ->
                        assertThat(
                                other
                                    .submit(worker::processOne)
                                    .get(5, java.util.concurrent.TimeUnit.SECONDS))
                            .isTrue())
                .doesNotThrowAnyException();
            assertThat(state()).containsEntry("applied_version", 1L).containsEntry("deleted", true);
          });
    }

    assertThat(worker.processOne()).isTrue();
    id = oldest;
    assertThat(state()).containsEntry("applied_version", 1L).containsEntry("deleted", false);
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
    var puts = new AtomicInteger();
    var gets = new AtomicInteger();
    fixture.createContext(
        "/internal/v1/inventory",
        exchange -> {
          if (exchange.getRequestMethod().equals("PUT")) puts.incrementAndGet();
          if (exchange.getRequestMethod().equals("GET")) gets.incrementAndGet();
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
      var labels =
          List.of(
              "null",
              "missing contract",
              "negative count",
              "count above cap",
              "wrong run",
              "nonarray items",
              "page above cap",
              "missing page entries",
              "wrong ordinal",
              "invalid version",
              "unsupported type");
      for (int index = 0; index < invalids.size(); index++) {
        String label = labels.get(index);
        response.set(invalids.get(index));
        // Contract dispatch is deliberately due; this test does not depend on wall-clock
        // progression.
        admin.update("UPDATE indexing.reconcile_runs SET retry_at='-infinity' WHERE id=?", run);
        assertThat(
                db.queryForMap(
                    "SELECT phase,retry_at<=now() AS due,(SELECT gated FROM indexing.generation_control) AS gated FROM indexing.reconcile_runs WHERE id=?",
                    run))
            .as("case %s selection", label)
            .containsEntry("phase", "inventory")
            .containsEntry("due", true)
            .containsEntry("gated", false);
        int beforePuts = puts.get(), beforeGets = gets.get();
        assertThatThrownBy(reconcile::advance)
            .as("case %s must validate its HTTP page", label)
            .isInstanceOf(RuntimeException.class);
        assertThat(puts.get())
            .as("case %s inventory creation requests", label)
            .isEqualTo(beforePuts + 1);
        assertThat(gets.get())
            .as("case %s inventory page requests", label)
            .isEqualTo(beforeGets + 1);
        assertThat(reconcile.status(run).get("inventory_cursor")).isEqualTo(0L);
        assertThat(db.queryForObject("SELECT count(*) FROM indexing.repairs", Integer.class))
            .isZero();
      }
      response.set(Map.of());
      admin.update("UPDATE indexing.reconcile_runs SET retry_at='-infinity' WHERE id=?", run);
      assertThat(reconcile.status(run)).containsEntry("phase", "inventory");
      assertThat(db.queryForObject("SELECT gated FROM indexing.generation_control", Boolean.class))
          .isFalse();
      int beforePuts = puts.get(), beforeGets = gets.get();
      reconcile.scheduled();
      assertThat(puts.get()).as("scheduled invalid creation").isEqualTo(beforePuts + 1);
      assertThat(gets.get()).as("scheduled invalid page").isEqualTo(beforeGets + 1);
      assertThat(reconcile.status(run).get("last_error"))
          .isEqualTo("dependency_or_contract_failure");
      admin.update("UPDATE indexing.reconcile_runs SET retry_at='-infinity' WHERE id=?", run);
      assertThat(reconcile.status(run)).containsEntry("phase", "inventory");
      assertThat(db.queryForObject("SELECT gated FROM indexing.generation_control", Boolean.class))
          .isFalse();
      beforePuts = puts.get();
      beforeGets = gets.get();
      status.set(410);
      assertThat(reconcile.advance()).as("expired snapshot dispatch").isTrue();
      assertThat(puts.get()).as("expired inventory creation").isEqualTo(beforePuts + 1);
      assertThat(gets.get()).as("expired creation must not request a page").isEqualTo(beforeGets);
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
        "INSERT INTO indexing.repairs(id,run_id,point_id,status) SELECT gen_random_uuid(),?,'1','done' FROM generate_series(1,400000)",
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
          .as(
              "repair %s: %s",
              "metadata", db.queryForList("SELECT status,last_error FROM indexing.repairs"))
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

  Generations generations(VectorIndex index) {
    return new Generations(db, tx, index, reconciliation(), embeddings, true);
  }

  void generationCycle(Generations service, Reconciliation repair, UUID operation) {
    for (int n = 0; n < 30 && !service.operation(operation).get("phase").equals("complete"); n++) {
      admin.update("UPDATE indexing.generation_operations SET retry_at=now()");
      service.advance();
      repair.advance();
      for (int j = 0; j < 30 && repair.repairOne(); j++) {}
      for (int j = 0; j < 30 && worker.processOne(); j++) {}
    }
    assertThat(service.operation(operation)).containsEntry("phase", "complete");
  }

  @Test
  void actualFenceWaitConsumesTransactionHttpBudgetBeforeSourceCall() throws Exception {
    var dataSource =
        new DriverManagerDataSource(postgres.getJdbcUrl(), "index_app", "test-only-index-password");
    var shortTx = new IndexConfig().transactions(dataSource);
    shortTx.setTimeout(3);
    var shortDb = new JdbcTemplate(dataSource);
    try (var blocker = dataSource.getConnection()) {
      blocker.setAutoCommit(false);
      blocker.createStatement().execute("SELECT pg_advisory_xact_lock(7410292)");
      var release =
          java.util.concurrent.CompletableFuture.runAsync(
              () -> {
                try {
                  Thread.sleep(1200);
                  blocker.commit();
                } catch (Exception failed) {
                  throw new RuntimeException(failed);
                }
              });
      int before = sourceCalls.get();
      assertThatThrownBy(
              () ->
                  HttpBudget.run(
                      () ->
                          shortTx.executeWithoutResult(
                              status -> {
                                MaintenanceFence.shared(shortDb);
                                source.get(tenant, "product", id);
                              })))
          .isInstanceOf(org.springframework.web.client.RestClientException.class);
      release.get(3, java.util.concurrent.TimeUnit.SECONDS);
      assertThat(sourceCalls.get()).isEqualTo(before);
      // A fresh normal transaction has a fresh scope after the failed one closes.
      assertThat((Projection) tx.execute(status -> source.get(tenant, "product", id))).isNotNull();
    }
  }

  @Test
  void boundedGenerationUpgradeFallbackRepairCrashAndTombstoneConverge() throws Exception {
    var base = BoundedDocumentTest.product("a".repeat(200), "x".repeat(4000));
    projection.set(
        new Projection(
            tenant, "product", id, 1, false, null, base.title(), base.text(), base.facts()));
    inventoryFixture();
    try {
      var service = generations(vectors);
      var repair = reconciliation();
      service.advance();
      UUID candidateId = UUID.randomUUID();
      service.submit(candidateId, new Generations.Request("rebuild", null, "v3"));
      generationCycle(service, repair, candidateId);
      UUID activate = UUID.randomUUID();
      service.submit(activate, new Generations.Request("activate", candidateId, null));
      generationCycle(service, repair, activate);
      var g = Generation.active(db);
      assertThat(g.template()).isEqualTo("v3");
      var order = BoundedDocumentTest.order();
      projection.set(
          new Projection(
              tenant,
              "order",
              id,
              1,
              false,
              order.ownerId(),
              order.title(),
              order.text(),
              order.facts()));
      acceptedLength.set(
          1000); // Actual model stand-in rejects both larger forms, only minimum fits.
      inbox.receive(event("order", 1));
      for (int n = 0; n < 8; n++) {
        due();
        worker.processOne();
      }
      var selected = BoundedDocument.render(projection.get(), 2);
      assertThat(vectors.matches(g, projection.get(), selected.hash(), 2))
          .as(
              "v3 selected state %s point %s",
              db.queryForList(
                  "SELECT * FROM indexing.generation_state WHERE generation_id=?", g.id()),
              vectors.point(g, json.valueToTree(g.pointId(projection.get()).toString())))
          .isTrue();
      assertThat(
              db.queryForMap(
                  "SELECT * FROM indexing.generation_state WHERE generation_id=? AND aggregate_type='order'",
                  g.id()))
          .containsEntry("document_variant", 2)
          .containsEntry("content_hash", selected.hash())
          .containsEntry("status", "applied");
      assertThat(
              db.queryForObject(
                  "SELECT status FROM indexing.generation_state WHERE generation_id=? AND aggregate_type='order'",
                  String.class,
                  Generation.LEGACY_ID))
          .isEqualTo("quarantined");
      int before = embeddingCalls.get();
      tx.executeWithoutResult(status -> worker.applyCurrent(g, tenant, "order", id, 1, true));
      assertThat(embeddingCalls.get()).isEqualTo(before);
      vectors.deletePoint(g, json.valueToTree(g.pointId(projection.get()).toString()));
      tx.executeWithoutResult(status -> worker.applyCurrent(g, tenant, "order", id, 1, true));
      assertThat(lastDocument.get()).isEqualTo(selected.content());
      assertThat(vectors.matches(g, projection.get(), selected.hash(), 2)).isTrue();
      // Payload corruption must not change the authoritative database-selected representation.
      qhttp
          .post()
          .uri("/collections/" + g.collection() + "/points/payload?wait=true")
          .body(
              Map.of(
                  "payload",
                  Map.of("document_variant", 0, "content_hash", "corrupt"),
                  "points",
                  List.of(g.pointId(projection.get()).toString())))
          .retrieve()
          .toBodilessEntity();
      assertThat(vectors.matches(g, projection.get(), selected.hash(), 2)).isFalse();
      tx.executeWithoutResult(status -> worker.applyCurrent(g, tenant, "order", id, 1, true));
      assertThat(lastDocument.get()).isEqualTo(selected.content());
      assertThat(vectors.matches(g, projection.get(), selected.hash(), 2)).isTrue();
      before = embeddingCalls.get();
      tx.executeWithoutResult(status -> worker.applyCurrent(g, tenant, "order", id, 1, false));
      assertThat(embeddingCalls.get()).isEqualTo(before + 1);
      var original = projection.get();
      projection.set(
          new Projection(
              tenant,
              "order",
              id,
              1,
              false,
              original.ownerId(),
              original.title(),
              original.text(),
              new Projection.Facts(
                  1,
                  null,
                  new Projection.Order(
                      "CONFIRMED",
                      original.facts().order().total(),
                      original.facts().order().lines()))));
      assertThatThrownBy(
              () ->
                  tx.executeWithoutResult(
                      status -> worker.applyCurrent(g, tenant, "order", id, 1, true)))
          .isInstanceOf(PermanentIndexException.class)
          .hasMessageContaining("without version");
      projection.set(original);
      // Remote effect survives local rollback; restart repeats a deterministic bounded ladder.
      var current = projection.get();
      projection.set(
          new Projection(
              tenant,
              "order",
              id,
              2,
              false,
              current.ownerId(),
              current.title(),
              current.text(),
              current.facts()));
      assertThatThrownBy(
              () ->
                  tx.executeWithoutResult(
                      status -> {
                        worker.applyCurrent(g, tenant, "order", id, 2, false);
                        throw new IllegalStateException("crash before database acknowledgement");
                      }))
          .isInstanceOf(IllegalStateException.class);
      assertThat(
              db.queryForObject(
                  "SELECT applied_version FROM indexing.generation_state WHERE generation_id=? AND aggregate_type='order'",
                  Long.class,
                  g.id()))
          .isEqualTo(1);
      tx.executeWithoutResult(status -> worker.applyCurrent(g, tenant, "order", id, 2, false));
      var v2 = BoundedDocument.render(projection.get(), 2);
      assertThat(vectors.matches(g, projection.get(), v2.hash(), 2)).isTrue();
      // A broken model rejecting even the minimum never turns a valid event into quarantine.
      var valid = projection.get();
      projection.set(
          new Projection(
              tenant,
              "order",
              id,
              3,
              false,
              valid.ownerId(),
              valid.title(),
              valid.text(),
              valid.facts()));
      acceptedLength.set(0);
      inbox.receive(event("order", 3));
      for (int n = 0; n < 16; n++) {
        due();
        worker.processOne();
      }
      assertThat(
              db.queryForMap(
                  "SELECT * FROM indexing.generation_state WHERE generation_id=? AND aggregate_type='order'",
                  g.id()))
          .containsEntry("status", "pending")
          .containsEntry("applied_version", 2L);
      acceptedLength.set(500);
      inbox.receive(event("order", 1));
      projection.set(new Projection(tenant, "order", id, 4, true, null, "", ""));
      inbox.receive(event("order", 4));
      for (int n = 0; n < 8; n++) {
        due();
        worker.processOne();
      }
      assertThat(vectors.point(g, json.valueToTree(g.pointId(current).toString()))).isNull();
      assertThat(
              db.queryForMap(
                  "SELECT * FROM indexing.generation_state WHERE generation_id=? AND aggregate_type='order'",
                  g.id()))
          .containsEntry("deleted", true)
          .containsEntry("document_variant", null)
          .containsEntry("content_hash", null);
    } finally {
      fixture.removeContext("/internal/v1/inventory");
    }
  }

  @Test
  void generationRebuildRetainsLiveWritesAndRollbackRevalidatesPhysicalState() throws Exception {
    inventoryFixture();
    try {
      var service = generations(vectors);
      var repair = reconciliation();
      inbox.receive(event("product", 1));
      worker.processOne();
      service.advance();
      assertThat(vectors.alias()).isEqualTo(VectorIndex.COLLECTION);
      UUID rebuild = UUID.randomUUID();
      service.submit(rebuild, new Generations.Request("rebuild", null, "v2"));
      assertThat(
              db.queryForObject(
                  "SELECT collection_ready FROM indexing.generations WHERE id=?",
                  Boolean.class,
                  rebuild))
          .isFalse();
      projection.set(p(2, false));
      inbox.receive(event("product", 2));
      assertThat(
              db.queryForObject(
                  "SELECT count(*) FROM indexing.generation_state WHERE aggregate_type='product'",
                  Integer.class))
          .isEqualTo(2);
      generationCycle(service, repair, rebuild);
      var candidate = Generation.get(db, rebuild);
      assertThat(candidate.pointId(p(2, false))).isNotEqualTo(VectorIndex.pointId(p(2, false)));
      assertThat(
              vectors.matches(
                  candidate, p(2, false), Hashes.sha256(candidate.document(p(2, false)))))
          .isTrue();
      UUID activate = UUID.randomUUID();
      service.submit(activate, new Generations.Request("activate", rebuild, null));
      generationCycle(service, repair, activate);
      assertThat(Generation.active(db).id()).isEqualTo(rebuild);
      assertThat(vectors.alias()).isEqualTo(candidate.collection());
      projection.set(p(3, false));
      inbox.receive(event("product", 3));
      while (worker.processOne()) {}
      assertThat(vectors.search(Generation.LEGACY, tenant, vector(), 10, null))
          .extracting(VectorIndex.Candidate::version)
          .containsExactly(3L);
      vectors.deletePoint(
          Generation.LEGACY,
          new com.fasterxml.jackson.databind.node.TextNode(
              VectorIndex.pointId(p(3, false)).toString()));
      UUID rollback = UUID.randomUUID();
      service.submit(rollback, new Generations.Request("rollback", Generation.LEGACY_ID, null));
      generationCycle(service, repair, rollback);
      assertThat(Generation.active(db)).isEqualTo(Generation.LEGACY);
      assertThat(vectors.search(tenant, vector(), 10))
          .extracting(VectorIndex.Candidate::version)
          .containsExactly(3L);
      projection.set(p(4, true));
      inbox.receive(event("product", 4));
      while (worker.processOne()) {}
      assertThat(vectors.search(candidate, tenant, vector(), 10, null)).isEmpty();
      assertThat(vectors.search(tenant, vector(), 10)).isEmpty();
      UUID prune = UUID.randomUUID();
      service.submit(prune, new Generations.Request("prune", rebuild, null));
      generationCycle(service, repair, prune);
      assertThat(vectors.exists(candidate)).isFalse();
      assertThatThrownBy(() -> vectors.upsert(candidate, p(4, false), vector()))
          .isInstanceOf(org.springframework.web.client.HttpClientErrorException.NotFound.class);
      assertThat(vectors.exists(candidate)).isFalse();
    } finally {
      fixture.removeContext("/internal/v1/inventory");
    }
  }

  @Test
  void candidateFailureCannotAcknowledgeActiveOrReopenSiblingQuarantine() throws Exception {
    var service = generations(vectors);
    service.advance();
    UUID candidateId = UUID.randomUUID();
    service.submit(candidateId, new Generations.Request("rebuild", null, "v2"));
    var candidate = Generation.get(db, candidateId);
    vectors.setup(candidate);
    admin.update("UPDATE indexing.generations SET collection_ready=true WHERE id=?", candidateId);
    inbox.receive(event("product", 1));
    admin.update(
        "UPDATE indexing.generation_state SET status='quarantined',attempts=5 WHERE generation_id=?",
        candidateId);
    worker.processOne();
    assertThat(
            db.queryForObject(
                "SELECT status FROM indexing.generation_state WHERE generation_id=?",
                String.class,
                candidateId))
        .isEqualTo("quarantined");
    assertThat(db.queryForObject("SELECT status FROM indexing.inbox", String.class))
        .isEqualTo("done");
    projection.set(p(2, false));
    inbox.receive(event("product", 2));
    admin.update(
        "UPDATE indexing.generation_state SET status='quarantined',attempts=5 WHERE generation_id=?",
        Generation.LEGACY_ID);
    worker.processOne();
    assertThat(
            db.queryForObject(
                "SELECT applied_version FROM indexing.generation_state WHERE generation_id=?",
                Long.class,
                candidateId))
        .isEqualTo(2L);
    assertThat(
            db.queryForObject(
                "SELECT status FROM indexing.generation_state WHERE generation_id=?",
                String.class,
                Generation.LEGACY_ID))
        .isEqualTo("quarantined");
    assertThat(
            db.queryForObject(
                "SELECT status FROM indexing.inbox WHERE aggregate_version=2", String.class))
        .isEqualTo("pending");
    inbox.receive(event("product", 2));
    assertThat(
            db.queryForObject(
                "SELECT status FROM indexing.generation_state WHERE generation_id=?",
                String.class,
                Generation.LEGACY_ID))
        .isEqualTo("quarantined");
  }

  @Test
  void generationRequestsAreIdempotentAndAbortPruneRetainAuditAndEnforceCaps() {
    var service = generations(vectors);
    service.advance();
    UUID id = UUID.randomUUID();
    var request = new Generations.Request("rebuild", null, "v2");
    service.submit(id, request);
    assertThat(service.submit(id, request).get("target_id")).isEqualTo(id);
    assertThatThrownBy(() -> service.submit(id, new Generations.Request("abort", id, null)))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    assertThatThrownBy(() -> service.submit(UUID.randomUUID(), request))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    assertThatThrownBy(
            () ->
                service.submit(
                    UUID.randomUUID(),
                    new Generations.Request("prune", Generation.LEGACY_ID, null)))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    UUID abort = UUID.randomUUID();
    service.submit(abort, new Generations.Request("abort", id, null));
    service.advance();
    assertThat(service.operation(id)).containsEntry("last_error", "generation_aborted");
    assertThatThrownBy(() -> service.submit(UUID.randomUUID(), request))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    UUID prune = UUID.randomUUID();
    service.submit(prune, new Generations.Request("prune", id, null));
    service.advance();
    assertThat(service.operation(prune)).containsEntry("phase", "complete");
    assertThat(
            db.queryForObject(
                "SELECT lifecycle FROM indexing.generations WHERE id=?", String.class, id))
        .isEqualTo("pruned");
    assertThatThrownBy(
            () -> service.submit(UUID.randomUUID(), new Generations.Request("rollback", id, null)))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    assertThat(service.status()).containsKeys("control", "generations", "operations", "work");
    // A previously timed-out setup request can arrive after prune: capacity blocks until sweep.
    var pruned = Generation.get(db, id);
    vectors.setup(pruned);
    assertThatThrownBy(() -> service.submit(UUID.randomUUID(), request))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    service.advance();
    assertThat(vectors.exists(pruned)).isFalse();

    assertThatThrownBy(
            () ->
                db.update("UPDATE indexing.generations SET template_revision='v1' WHERE id=?", id))
        .isInstanceOf(org.springframework.dao.DataAccessException.class);
    assertThatThrownBy(() -> db.update("UPDATE indexing.generation_intents SET target_id=?", id))
        .isInstanceOf(org.springframework.dao.DataAccessException.class);
    assertThatThrownBy(() -> db.update("DELETE FROM indexing.generations WHERE id=?", id))
        .isInstanceOf(org.springframework.dao.DataAccessException.class);
  }

  @Test
  void durableAliasIntentSurvivesEffectBeforeAcknowledgementAndLateOldAliasAfterRollback()
      throws Exception {
    inventoryFixture();
    try {
      var service = generations(vectors);
      var repair = reconciliation();
      service.advance();
      UUID id = UUID.randomUUID();
      service.submit(id, new Generations.Request("rebuild", null, "v2"));
      generationCycle(service, repair, id);
      var candidate = Generation.get(db, id);
      var ambiguous = org.mockito.Mockito.spy(vectors);
      org.mockito.Mockito.doAnswer(
              invocation -> {
                vectors.switchAlias(invocation.getArgument(0), invocation.getArgument(1));
                throw new IllegalStateException("response lost");
              })
          .when(ambiguous)
          .switchAlias(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
      var broken = generations(ambiguous);
      UUID activate = UUID.randomUUID();
      broken.submit(activate, new Generations.Request("activate", id, null));
      assertThatThrownBy(broken::advance).isInstanceOf(IllegalStateException.class);
      assertThat(db.queryForObject("SELECT gated FROM indexing.generation_control", Boolean.class))
          .isTrue();
      assertThat(vectors.alias()).isEqualTo(candidate.collection());
      var event = event("product", 2);
      assertThatThrownBy(() -> inbox.receive(event)).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> service.read(g -> vectors.search(g, tenant, vector(), 10, null)))
          .isInstanceOf(IllegalStateException.class);
      service.resume();
      assertThat(Generation.active(db).id()).isEqualTo(id);
      UUID rollback = UUID.randomUUID();
      service.submit(rollback, new Generations.Request("rollback", Generation.LEGACY_ID, null));
      generationCycle(service, repair, rollback);
      // A delayed earlier remote request arrives AFTER newer rollback; actual operations stay
      // physical.
      vectors.switchAlias(VectorIndex.COLLECTION, candidate);
      assertThatThrownBy(() -> service.read(g -> vectors.search(g, tenant, vector(), 10, null)))
          .isInstanceOf(IllegalStateException.class);
      assertThat(db.queryForObject("SELECT gated FROM indexing.generation_control", Boolean.class))
          .isTrue();
      assertThat(Generation.active(db)).isEqualTo(Generation.LEGACY);
      service.resume();
      assertThat(vectors.alias()).isEqualTo(VectorIndex.COLLECTION);
      assertThat(service.<UUID>read(g -> g.id())).isEqualTo(Generation.LEGACY_ID);
    } finally {
      fixture.removeContext("/internal/v1/inventory");
    }
  }

  @Test
  void v4UpgradePreservesLegacyPhysicalIdsAppliedHistoryAndRuntimePrivileges() {
    vectors.upsert(p(7, false), vector());
    admin.execute("CREATE DATABASE generation_upgrade");
    String url = postgres.getJdbcUrl().replace("/test", "/generation_upgrade");
    var ds = new DriverManagerDataSource(url, postgres.getUsername(), postgres.getPassword());
    var owner = new JdbcTemplate(ds);
    try {
      Flyway.configure().dataSource(ds).target("4").load().migrate();
      owner.update(
          "INSERT INTO indexing.state(tenant_id,aggregate_type,aggregate_id,desired_version,applied_version,deleted,status,content_hash) VALUES(?,'product',?,7,7,false,'applied',?)",
          tenant,
          id,
          Hashes.sha256("Synthetic monitor\nUSB C display"));
      owner.update(
          "INSERT INTO indexing.state(tenant_id,aggregate_type,aggregate_id,desired_version,applied_version,deleted,status) VALUES(?,'product',?,9,9,true,'applied')",
          tenant,
          UUID.randomUUID());
      Flyway.configure().dataSource(ds).load().migrate();
      var runtime =
          new JdbcTemplate(
              new DriverManagerDataSource(url, "index_app", "test-only-index-password"));
      var legacy = Generation.active(runtime);
      assertThat(legacy).isEqualTo(Generation.LEGACY);
      assertThat(
              vectors.matches(
                  legacy, p(7, false), Hashes.sha256("Synthetic monitor\nUSB C display")))
          .isTrue();
      assertThat(
              runtime.queryForObject(
                  "SELECT count(*) FROM indexing.generation_state WHERE applied_version=desired_version",
                  Integer.class))
          .isEqualTo(2);
      assertThat(
              runtime.queryForObject(
                  "SELECT applied_version FROM indexing.generation_state WHERE deleted",
                  Long.class))
          .isEqualTo(9);
      for (String assignment :
          List.of(
              "id=gen_random_uuid()",
              "collection='legacy_other'",
              "model_revision='wrong'",
              "dimensions=3",
              "distance='Dot'",
              "template_revision='v2'",
              "query_revision='other'",
              "legacy_ids=false",
              "created_at=now()"))
        assertThatThrownBy(() -> runtime.update("UPDATE indexing.generations SET " + assignment))
            .isInstanceOf(org.springframework.dao.DataAccessException.class);
      runtime.update("UPDATE indexing.generations SET collection_ready=true");
      assertThatThrownBy(() -> runtime.queryForList("SELECT * FROM public.flyway_schema_history"))
          .isInstanceOf(org.springframework.dao.DataAccessException.class);
      assertThatThrownBy(() -> runtime.update("DELETE FROM indexing.generation_state"))
          .isInstanceOf(org.springframework.dao.DataAccessException.class);
    } finally {
      admin.execute("DROP DATABASE generation_upgrade WITH (FORCE)");
    }
  }

  @Test
  void searchPinsDescriptorAcrossConcurrentSwitchAndModelWait() throws Exception {
    inventoryFixture();
    var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    try {
      var service = generations(vectors);
      var repair = reconciliation();
      service.advance();
      UUID target = UUID.randomUUID();
      service.submit(target, new Generations.Request("rebuild", null, "v2"));
      generationCycle(service, repair, target);
      UUID activation = UUID.randomUUID();
      service.submit(activation, new Generations.Request("activate", target, null));
      var reader =
          pool.submit(
              () ->
                  service.read(
                      g -> {
                        entered.countDown();
                        try {
                          if (!release.await(5, java.util.concurrent.TimeUnit.SECONDS))
                            throw new IllegalStateException("latch");
                        } catch (InterruptedException e) {
                          throw new RuntimeException(e);
                        }
                        vectors.search(g, tenant, embeddings.embed("query"), 10, null);
                        return g.id();
                      }));
      assertThat(entered.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      var switcher = pool.submit(service::advance);
      long deadline = System.nanoTime() + java.time.Duration.ofSeconds(2).toNanos();
      boolean blocked = false;
      while (System.nanoTime() < deadline) {
        blocked =
            admin.queryForObject(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'SELECT pg_advisory_xact_lock(7410292)%')",
                Boolean.class);
        if (blocked) break;
        Thread.sleep(10);
      }
      assertThat(blocked).isTrue();
      assertThat(Generation.active(db).id()).isEqualTo(Generation.LEGACY_ID);
      release.countDown();
      assertThat(reader.get(10, java.util.concurrent.TimeUnit.SECONDS))
          .isEqualTo(Generation.LEGACY_ID);
      switcher.get(10, java.util.concurrent.TimeUnit.SECONDS);
      assertThat(Generation.active(db).id()).isEqualTo(target);
    } finally {
      release.countDown();
      pool.shutdownNow();
      fixture.removeContext("/internal/v1/inventory");
    }
  }

  @Test
  void terminalValidationErrorsAndAuditCapsAreExplicit() {
    var service = generations(vectors);
    service.advance();
    UUID id = UUID.randomUUID();
    service.submit(id, new Generations.Request("rebuild", null, "v2"));
    service.advance();
    UUID run = (UUID) service.operation(id).get("run_id");
    admin.update("UPDATE indexing.reconcile_runs SET phase='expired' WHERE id=?", run);
    admin.update("UPDATE indexing.generation_operations SET retry_at=now()");
    service.advance();
    assertThat(service.operation(id))
        .containsEntry("phase", "failed")
        .containsEntry("last_error", "expired");
    UUID abort = UUID.randomUUID();
    service.submit(abort, new Generations.Request("abort", id, null));
    service.advance();
    UUID prune = UUID.randomUUID();
    service.submit(prune, new Generations.Request("prune", id, null));
    service.advance();
    admin.update(
        "INSERT INTO indexing.generations(id,collection,model_revision,dimensions,distance,template_revision,query_revision,lifecycle) SELECT gen_random_uuid(),'legacy_audit_'||n,?,1024,'Cosine','v2','raw-v1','pruned' FROM generate_series(1,30)n",
        VectorIndex.MODEL);
    assertThatThrownBy(
            () -> service.submit(UUID.randomUUID(), new Generations.Request("rebuild", null, "v2")))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    for (var request :
        List.of(
            new Generations.Request("bad", null, null),
            new Generations.Request("rebuild", null, "v999"),
            new Generations.Request("rebuild", UUID.randomUUID(), "v2"),
            new Generations.Request("activate", null, null),
            new Generations.Request("prune", id, "v2")))
      assertThatThrownBy(() -> service.submit(UUID.randomUUID(), request))
          .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    assertThatThrownBy(() -> service.submit(null, new Generations.Request("rebuild", null, "v2")))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    assertThatThrownBy(() -> service.submit(UUID.randomUUID(), null))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    assertThatThrownBy(() -> service.operation(UUID.randomUUID()))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    admin.update(
        "INSERT INTO indexing.generation_operations(id,kind,target_id,phase) SELECT gen_random_uuid(),'activate',?,'complete' FROM generate_series(1,10000)",
        Generation.LEGACY_ID);
    assertThatThrownBy(
            () -> service.submit(UUID.randomUUID(), new Generations.Request("activate", id, null)))
        .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
  }

  @Test
  void activationRefusesBacklogQuarantineAndUnreviewedRuntimeContracts() throws Exception {
    inventoryFixture();
    try {
      var service = generations(vectors);
      var repair = reconciliation();
      service.advance();
      UUID id = UUID.randomUUID();
      service.submit(id, new Generations.Request("rebuild", null, "v2"));
      generationCycle(service, repair, id);
      UUID activate = UUID.randomUUID();
      service.submit(activate, new Generations.Request("activate", id, null));
      admin.update(
          "UPDATE indexing.generation_state SET status='quarantined' WHERE generation_id=?", id);
      service.advance();
      assertThat(service.operation(activate).get("phase")).isEqualTo("pending");
      assertThat(Generation.active(db).id()).isEqualTo(Generation.LEGACY_ID);
      admin.update(
          "UPDATE indexing.generation_state SET status='pending' WHERE generation_id=?", id);
      while (worker.processOne()) {}
      admin.update("UPDATE indexing.generations SET model_revision='unreviewed' WHERE id=?", id);
      admin.update("UPDATE indexing.generation_operations SET retry_at=now()");
      assertThatThrownBy(service::advance).isInstanceOf(PermanentIndexException.class);
      assertThat(Generation.active(db).id()).isEqualTo(Generation.LEGACY_ID);
      admin.update(
          "UPDATE indexing.generations SET model_revision=? WHERE id=?", VectorIndex.MODEL, id);
      admin.update("UPDATE indexing.generation_operations SET retry_at=now()");
      service.advance();
      assertThat(Generation.active(db).id()).isEqualTo(id);
    } finally {
      fixture.removeContext("/internal/v1/inventory");
    }
  }

  @Test
  @org.junit.jupiter.api.Timeout(40)
  void actualTimedOutOldAliasHttpRequestAfterRollbackFailsClosedAndRepairsLatestIntent()
      throws Exception {
    inventoryFixture();
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    var executor = java.util.concurrent.Executors.newCachedThreadPool();
    server.setExecutor(executor);
    var release = new java.util.concurrent.CountDownLatch(1);
    var forwarded = new java.util.concurrent.CountDownLatch(1);
    var hold = new AtomicBoolean(true);
    String qurl = "http://" + qdrant.getHost() + ":" + qdrant.getMappedPort(6333);
    var http = java.net.http.HttpClient.newHttpClient();
    server.createContext(
        "/",
        exchange -> {
          boolean delayed =
              exchange.getRequestURI().getPath().equals("/collections/aliases")
                  && hold.getAndSet(false);
          byte[] body = exchange.getRequestBody().readAllBytes();
          try {
            if (delayed && !release.await(20, java.util.concurrent.TimeUnit.SECONDS))
              throw new IllegalStateException("late request latch");
            var response =
                http.send(
                    java.net.http.HttpRequest.newBuilder(
                            java.net.URI.create(qurl + exchange.getRequestURI()))
                        .timeout(java.time.Duration.ofSeconds(4))
                        .header("Content-Type", "application/json")
                        .method(
                            exchange.getRequestMethod(),
                            java.net.http.HttpRequest.BodyPublishers.ofByteArray(body))
                        .build(),
                    java.net.http.HttpResponse.BodyHandlers.ofByteArray());
            if (delayed) forwarded.countDown();
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(response.statusCode(), response.body().length);
            exchange.getResponseBody().write(response.body());
          } catch (Exception failed) {
            if (!delayed) throw new RuntimeException(failed);
          } finally {
            exchange.close();
          }
        });
    server.start();
    try {
      var service = generations(vectors);
      var repair = reconciliation();
      service.advance();
      UUID target = UUID.randomUUID();
      service.submit(target, new Generations.Request("rebuild", null, "v2"));
      generationCycle(service, repair, target);
      var delayed =
          generations(new VectorIndex("http://127.0.0.1:" + server.getAddress().getPort(), ""));
      UUID activate = UUID.randomUUID();
      delayed.submit(activate, new Generations.Request("activate", target, null));
      assertThatThrownBy(delayed::advance)
          .isInstanceOf(org.springframework.web.client.RestClientException.class)
          .hasRootCauseInstanceOf(java.net.SocketTimeoutException.class);
      assertThat(db.queryForObject("SELECT gated FROM indexing.generation_control", Boolean.class))
          .isTrue();
      assertThat(vectors.alias()).isEqualTo(VectorIndex.COLLECTION);
      service.resume();
      assertThat(Generation.active(db).id()).isEqualTo(target);
      UUID rollback = UUID.randomUUID();
      service.submit(rollback, new Generations.Request("rollback", Generation.LEGACY_ID, null));
      generationCycle(service, repair, rollback);
      release.countDown();
      assertThat(forwarded.await(4, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      assertThat(vectors.alias()).isEqualTo(Generation.get(db, target).collection());
      assertThatThrownBy(() -> service.read(g -> vectors.search(g, tenant, vector(), 10, null)))
          .isInstanceOf(IllegalStateException.class);
      service.resume();
      assertThat(vectors.alias()).isEqualTo(VectorIndex.COLLECTION);
    } finally {
      release.countDown();
      server.stop(0);
      executor.shutdownNow();
      fixture.removeContext("/internal/v1/inventory");
    }
  }

  UUID recoveryOperation(UUID generation) {
    return db.queryForObject(
        "SELECT id FROM indexing.generation_operations WHERE kind='recover' AND target_id=? ORDER BY created_at DESC LIMIT 1",
        UUID.class,
        generation);
  }

  @Test
  void fullActiveCollectionLossRefillsFromSourceBeforeUngatingAndFailedRecoveryRemainsClosed()
      throws Exception {
    inventoryFixture();
    try {
      var service = generations(vectors);
      var repair = reconciliation();
      service.advance();
      inbox.receive(event("product", 1));
      worker.processOne();
      vectors.drop(Generation.LEGACY);
      service.advance();
      UUID recover = recoveryOperation(Generation.LEGACY_ID);
      assertThat(vectors.exists(Generation.LEGACY)).isTrue();
      assertThat(
              db.queryForObject(
                  "SELECT recovery_required FROM indexing.generations WHERE id=?",
                  Boolean.class,
                  Generation.LEGACY_ID))
          .isTrue();
      assertThat(
              db.queryForObject(
                  "SELECT applied_version FROM indexing.generation_state WHERE aggregate_type='product'",
                  Long.class))
          .isEqualTo(1);
      assertThatThrownBy(() -> service.read(g -> vectors.search(g, tenant, vector(), 10, null)))
          .isInstanceOf(IllegalStateException.class);
      var newer = event("product", 2);
      assertThatThrownBy(() -> inbox.receive(newer)).isInstanceOf(IllegalStateException.class);
      UUID run = (UUID) service.operation(recover).get("run_id");
      admin.update("UPDATE indexing.reconcile_runs SET phase='expired' WHERE id=?", run);
      admin.update("UPDATE indexing.generation_operations SET retry_at=now()");
      service.advance();
      assertThat(service.operation(recover)).containsEntry("phase", "failed");
      service.resume();
      assertThat(db.queryForObject("SELECT gated FROM indexing.generation_control", Boolean.class))
          .isTrue();
      UUID retry = UUID.randomUUID();
      service.submit(retry, new Generations.Request("recover", Generation.LEGACY_ID, null));
      projection.set(p(2, false));
      var restarted = generations(vectors);
      generationCycle(restarted, repair, retry);
      assertThat(db.queryForObject("SELECT gated FROM indexing.generation_control", Boolean.class))
          .isFalse();
      assertThat(vectors.search(tenant, vector(), 10))
          .extracting(VectorIndex.Candidate::version)
          .containsExactly(2L);
      inbox.receive(newer);
      while (worker.processOne()) {}
      assertThat(
              db.queryForObject(
                  "SELECT count(*) FROM indexing.inbox WHERE status='pending'", Integer.class))
          .isZero();
      assertThat(service.operation(recover)).containsEntry("phase", "failed");
    } finally {
      fixture.removeContext("/internal/v1/inventory");
    }
  }

  @Test
  void collectionLossDuringPendingSwitchPreservesIntentAndRetiredLossRevalidatesBeforeRollback()
      throws Exception {
    inventoryFixture();
    try {
      var service = generations(vectors);
      var repair = reconciliation();
      service.advance();
      UUID candidateId = UUID.randomUUID();
      service.submit(candidateId, new Generations.Request("rebuild", null, "v2"));
      generationCycle(service, repair, candidateId);
      var candidate = Generation.get(db, candidateId);
      var unavailable = org.mockito.Mockito.spy(vectors);
      org.mockito.Mockito.doThrow(new IllegalStateException("before alias"))
          .when(unavailable)
          .switchAlias(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
      var interrupted = generations(unavailable);
      UUID activate = UUID.randomUUID();
      interrupted.submit(activate, new Generations.Request("activate", candidateId, null));
      assertThatThrownBy(interrupted::advance).isInstanceOf(IllegalStateException.class);
      vectors.drop(candidate);
      service.advance();
      assertThat(db.queryForObject("SELECT intent_id FROM indexing.generation_control", UUID.class))
          .isEqualTo(activate);
      UUID recovery = recoveryOperation(candidateId);
      generationCycle(service, repair, recovery);
      assertThat(Generation.active(db).id()).isEqualTo(candidateId);
      assertThat(service.operation(activate)).containsEntry("phase", "complete");
      assertThat(vectors.search(candidate, tenant, vector(), 10, null)).hasSize(1);
      vectors.drop(Generation.LEGACY);
      service.advance();
      assertThat(db.queryForObject("SELECT gated FROM indexing.generation_control", Boolean.class))
          .isFalse();
      assertThat(service.<UUID>read(Generation::id)).isEqualTo(candidateId);
      UUID retainedRecovery = recoveryOperation(Generation.LEGACY_ID);
      generationCycle(service, repair, retainedRecovery);
      assertThat(vectors.search(tenant, vector(), 10)).hasSize(1);
      UUID rollback = UUID.randomUUID();
      service.submit(rollback, new Generations.Request("rollback", Generation.LEGACY_ID, null));
      generationCycle(service, repair, rollback);
      assertThat(Generation.active(db).id()).isEqualTo(Generation.LEGACY_ID);
    } finally {
      fixture.removeContext("/internal/v1/inventory");
    }
  }

  @Test
  void unrelatedDrainingRunCannotStarveCandidateAndFailedRepairsBecomeExplicitFailure() {
    var service = generations(vectors);
    service.advance();
    UUID candidateId = UUID.randomUUID();
    service.submit(candidateId, new Generations.Request("rebuild", null, "v2"));
    var candidate = Generation.get(db, candidateId);
    vectors.setup(candidate);
    admin.update("UPDATE indexing.generations SET collection_ready=true WHERE id=?", candidateId);
    var repair = reconciliation();
    UUID old = repair.start();
    admin.update("UPDATE indexing.reconcile_runs SET phase='draining' WHERE id=?", old);
    UUID failed = enqueue(old, p(1, false));
    admin.update("UPDATE indexing.repairs SET status='failed' WHERE id=?", failed);
    UUID next = repair.start(candidateId, true);
    admin.update("UPDATE indexing.reconcile_runs SET phase='physical' WHERE id=?", next);
    repair.advance();
    assertThat(repair.status(old))
        .containsEntry("phase", "expired")
        .containsEntry("last_error", "repair_failed");
    repair.advance();
    assertThat(repair.status(next).get("phase")).isEqualTo("draining");
  }

  @Test
  void candidateRegisteredBeforeSnapshotCatchesLiveUuidBehindCursorAndNewDeletion()
      throws Exception {
    UUID original = UUID.fromString("ffffffff-ffff-ffff-ffff-fffffffffff0"),
        behind = UUID.fromString("00000000-0000-0000-0000-000000000010");
    id = original;
    projection.set(p(1, false));
    var entities = new java.util.concurrent.ConcurrentHashMap<UUID, Projection>();
    entities.put(original, p(1, false));
    var registered = new AtomicBoolean();
    var target = new AtomicReference<UUID>();
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/internal/v1/projections",
        e -> {
          String path = e.getRequestURI().getPath();
          Projection item =
              entities.get(UUID.fromString(path.substring(path.lastIndexOf('/') + 1)));
          byte[] body = json.writeValueAsBytes(item);
          e.getResponseHeaders().set("Content-Type", "application/json");
          e.sendResponseHeaders(item == null ? 404 : 200, body.length);
          e.getResponseBody().write(body);
          e.close();
        });
    server.createContext(
        "/internal/v1/inventory",
        e -> {
          UUID run =
              UUID.fromString(
                  e.getRequestURI().getPath().substring("/internal/v1/inventory/".length()));
          Map<String, Object> response = Map.of();
          if (e.getRequestMethod().equals("PUT"))
            registered.set(
                db.queryForObject(
                        "SELECT count(*) FROM indexing.generations WHERE id=?",
                        Integer.class,
                        target.get())
                    == 1);
          else {
            long after = Long.parseLong(e.getRequestURI().getQuery().split("[=&]")[1]);
            response =
                Map.of(
                    "run_id",
                    run,
                    "item_count",
                    1,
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
                                original,
                                "aggregate_version",
                                1))
                        : List.of());
          }
          byte[] body = json.writeValueAsBytes(response);
          e.getResponseHeaders().set("Content-Type", "application/json");
          e.sendResponseHeaders(200, body.length);
          e.getResponseBody().write(body);
          e.close();
        });
    server.start();
    try {
      var current =
          new SourceClient("http://127.0.0.1:" + server.getAddress().getPort(), TOKEN, TOKEN);
      var processing = new IndexWorker(db, tx, current, vectors, embeddings, true);
      var repair = new Reconciliation(db, tx, current, vectors, processing, json, true);
      var service = new Generations(db, tx, vectors, repair, embeddings, true);
      service.advance();
      inbox.receive(event("product", 1));
      processing.processOne(); // admitted before registration
      target.set(UUID.randomUUID());
      service.submit(target.get(), new Generations.Request("rebuild", null, "v2"));
      service.advance();
      repair.advance();
      assertThat(registered).isTrue();
      repair.repairOne();
      id = behind;
      entities.put(behind, p(1, false));
      inbox.receive(event("product", 1));
      while (processing.processOne()) {}
      id = original;
      entities.put(original, p(2, true));
      inbox.receive(event("product", 2));
      while (processing.processOne()) {}
      for (int n = 0;
          n < 15 && !service.operation(target.get()).get("phase").equals("complete");
          n++) {
        admin.update("UPDATE indexing.generation_operations SET retry_at=now()");
        service.advance();
        repair.advance();
        while (repair.repairOne()) {}
        while (processing.processOne()) {}
      }
      assertThat(service.operation(target.get())).containsEntry("phase", "complete");
      for (var generation : List.of(Generation.LEGACY, Generation.get(db, target.get())))
        assertThat(vectors.search(generation, tenant, vector(), 10, null))
            .extracting(VectorIndex.Candidate::id)
            .containsExactly(behind);
    } finally {
      server.stop(0);
    }
  }

  @Test
  void pruneAfterRemoteEffectBeforeAcknowledgementResumesWithoutRecreation() {
    var service = generations(vectors);
    service.advance();
    UUID id = UUID.randomUUID();
    service.submit(id, new Generations.Request("rebuild", null, "v2"));
    var candidate = Generation.get(db, id);
    vectors.setup(candidate);
    admin.update("UPDATE indexing.generations SET collection_ready=true WHERE id=?", id);
    UUID abort = UUID.randomUUID();
    service.submit(abort, new Generations.Request("abort", id, null));
    service.advance();
    var interrupted = org.mockito.Mockito.spy(vectors);
    org.mockito.Mockito.doAnswer(
            invocation -> {
              vectors.drop(candidate);
              throw new IllegalStateException("lost delete response");
            })
        .when(interrupted)
        .drop(candidate);
    var crash = generations(interrupted);
    UUID prune = UUID.randomUUID();
    crash.submit(prune, new Generations.Request("prune", id, null));
    assertThatThrownBy(crash::advance).isInstanceOf(IllegalStateException.class);
    assertThat(vectors.exists(candidate)).isFalse();
    assertThat(
            db.queryForObject(
                "SELECT lifecycle FROM indexing.generations WHERE id=?", String.class, id))
        .isEqualTo("pruning");
    admin.update("UPDATE indexing.generation_operations SET retry_at=now()");
    service.advance();
    assertThat(service.operation(prune)).containsEntry("phase", "complete");
    assertThat(vectors.exists(candidate)).isFalse();
    assertThat(service.submit(prune, new Generations.Request("prune", id, null)))
        .containsEntry("phase", "complete");
  }

  @Test
  void cutoverAcknowledgesCandidateHealedReceiptsWithoutNewEventAndInactiveCandidateCannot()
      throws Exception {
    inventoryFixture();
    try {
      var service = generations(vectors);
      var repair = reconciliation();
      var ack = new ReceiptAcknowledgements(db, tx, true);
      service.advance();
      var receipt = event("product", 2);
      inbox.receive(receipt);
      for (int attempt = 0; attempt < 5; attempt++) {
        due();
        worker.processOne();
      }
      assertThat(state()).containsEntry("status", "quarantined");
      projection.set(p(2, false));
      UUID candidate = UUID.randomUUID();
      service.submit(candidate, new Generations.Request("rebuild", null, "v2"));
      generationCycle(service, repair, candidate);
      inbox.receive(receipt);
      assertThat(ack.sweep().acknowledged()).isZero();
      assertThat(db.queryForObject("SELECT status FROM indexing.inbox", String.class))
          .isEqualTo("pending");
      UUID activate = UUID.randomUUID();
      service.submit(activate, new Generations.Request("activate", candidate, null));
      generationCycle(service, repair, activate);
      assertThat(db.queryForObject("SELECT status FROM indexing.inbox", String.class))
          .isEqualTo("pending");
      // No new event, worker or reconciliation call after activation: the bounded sweep closes it.
      assertThat(ack.sweep()).isEqualTo(new ReceiptAcknowledgements.Batch(1, 1));
      assertThat(db.queryForObject("SELECT status FROM indexing.inbox", String.class))
          .isEqualTo("done");
      assertThat(ack.sweep()).isEqualTo(new ReceiptAcknowledgements.Batch(0, 0));
    } finally {
      fixture.removeContext("/internal/v1/inventory");
    }
  }

  @Test
  void receiptSweepPagesPastIneligibleOldestWrapsNewIdsAndPreservesFutureQuarantineAndMarkers()
      throws Exception {
    var ack = new ReceiptAcknowledgements(db, tx, true);
    inbox.receive(event("product", 1));
    worker.processOne();
    admin.update(
        "UPDATE indexing.generation_state SET desired_version=3,status='quarantined' WHERE aggregate_type='product'");
    // 110 earlier ineligible UUIDs cannot starve an eligible receipt behind them.
    admin.update(
        "INSERT INTO indexing.inbox(event_id,event_hash,topic,partition_id,offset_id,tenant_id,aggregate_type,aggregate_id,aggregate_version,status) SELECT ('00000000-0000-0000-0000-'||lpad(n::text,12,'0'))::uuid,repeat('1',64),'synthetic',0,n,?,'product',?,9,'pending' FROM generate_series(1,110)n",
        tenant,
        id);
    UUID eligible = UUID.fromString("ffffffff-ffff-ffff-ffff-fffffffffff0");
    admin.update(
        "INSERT INTO indexing.inbox(event_id,event_hash,topic,partition_id,offset_id,tenant_id,aggregate_type,aggregate_id,aggregate_version,status) VALUES(?,repeat('2',64),'synthetic',0,111,?,'product',?,1,'pending')",
        eligible,
        tenant,
        id);
    assertThat(ack.sweep()).isEqualTo(new ReceiptAcknowledgements.Batch(100, 0));
    assertThat(ack.sweep()).isEqualTo(new ReceiptAcknowledgements.Batch(11, 1));
    UUID behind = UUID.fromString("00000000-0000-0000-0000-000000000000");
    admin.update(
        "INSERT INTO indexing.inbox(event_id,event_hash,topic,partition_id,offset_id,tenant_id,aggregate_type,aggregate_id,aggregate_version,status) VALUES(?,repeat('3',64),'synthetic',0,112,?,'product',?,1,'pending')",
        behind,
        tenant,
        id);
    assertThat(ack.sweep()).isEqualTo(new ReceiptAcknowledgements.Batch(0, 0));
    assertThat(ack.sweep()).isEqualTo(new ReceiptAcknowledgements.Batch(100, 1));
    assertThat(
            db.queryForObject(
                "SELECT count(*) FROM indexing.inbox WHERE status='pending'", Integer.class))
        .isEqualTo(110);
    admin.update(
        "INSERT INTO indexing.inbox(event_id,event_hash,topic,partition_id,offset_id,status) VALUES(?,repeat('4',64),'synthetic',0,113,'quarantined')",
        UUID.randomUUID());
    id = UUID.randomUUID();
    inbox.receive(event("customer", 2));
    worker.processOne();
    id = UUID.randomUUID();
    projection.set(p(2, true));
    inbox.receive(event("product", 2));
    worker.processOne();
    admin.update("UPDATE indexing.inbox SET status='pending' WHERE aggregate_version=2");
    for (int round = 0; round < 5; round++) ack.sweep();
    assertThat(
            db.queryForObject(
                "SELECT count(*) FROM indexing.inbox WHERE aggregate_version=2 AND status='done'",
                Integer.class))
        .isEqualTo(2);
    assertThat(
            db.queryForObject(
                "SELECT count(*) FROM indexing.inbox WHERE status='quarantined'", Integer.class))
        .isEqualTo(1);
    admin.update("UPDATE indexing.generation_control SET gated=true");
    var before = db.queryForMap("SELECT * FROM indexing.receipt_ack_cursor");
    assertThatThrownBy(ack::sweep).isInstanceOf(IllegalStateException.class);
    ack.scheduled();
    assertThat(db.queryForMap("SELECT * FROM indexing.receipt_ack_cursor")).isEqualTo(before);
    new ReceiptAcknowledgements(db, tx, false).scheduled();
  }

  @Test
  void receiptSweepPinsActiveWithSharedFenceAndOtherSweeperSkipsHeldCursor() throws Exception {
    var ack = new ReceiptAcknowledgements(db, tx, true);
    inbox.receive(event("product", 1));
    worker.processOne();
    admin.update("UPDATE indexing.inbox SET status='pending'");
    admin.execute(
        "CREATE FUNCTION indexing.hold_receipt_ack() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(7410399); RETURN NEW; END $$");
    admin.execute(
        "CREATE TRIGGER hold_receipt_ack BEFORE UPDATE ON indexing.inbox FOR EACH ROW EXECUTE FUNCTION indexing.hold_receipt_ack()");
    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    var pool = java.util.concurrent.Executors.newFixedThreadPool(3);
    try {
      var holder =
          pool.submit(
              () ->
                  tx.execute(
                      status -> {
                        db.execute("SELECT pg_advisory_xact_lock(7410399)");
                        entered.countDown();
                        try {
                          release.await(5, java.util.concurrent.TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                          throw new RuntimeException(e);
                        }
                        return true;
                      }));
      assertThat(entered.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      var sweeping = pool.submit(ack::sweep);
      long deadline = System.nanoTime() + java.time.Duration.ofSeconds(2).toNanos();
      boolean held = false;
      while (System.nanoTime() < deadline) {
        held =
            admin.queryForObject(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'UPDATE indexing.inbox i SET status=%')",
                Boolean.class);
        if (held) break;
        Thread.sleep(10);
      }
      assertThat(held).isTrue();
      assertThat(ack.sweep()).isEqualTo(new ReceiptAcknowledgements.Batch(0, 0));
      var switcher =
          pool.submit(
              () ->
                  tx.execute(
                      status -> {
                        MaintenanceFence.exclusive(db);
                        return true;
                      }));
      deadline = System.nanoTime() + java.time.Duration.ofSeconds(2).toNanos();
      boolean blocked = false;
      while (System.nanoTime() < deadline) {
        blocked =
            admin.queryForObject(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'SELECT pg_advisory_xact_lock(7410292)%')",
                Boolean.class);
        if (blocked) break;
        Thread.sleep(10);
      }
      assertThat(blocked).isTrue();
      release.countDown();
      assertThat(holder.get(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      assertThat(sweeping.get(10, java.util.concurrent.TimeUnit.SECONDS))
          .isEqualTo(new ReceiptAcknowledgements.Batch(1, 1));
      assertThat(switcher.get(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
    } finally {
      release.countDown();
      pool.shutdownNow();
      admin.execute("DROP TRIGGER hold_receipt_ack ON indexing.inbox");
      admin.execute("DROP FUNCTION indexing.hold_receipt_ack()");
    }
  }

  @Test
  void receiptSweepAdvancesPastLockedPageAndRevisitsAfterWrap() throws Exception {
    var ack = new ReceiptAcknowledgements(db, tx, true);
    inbox.receive(event("product", 1));
    worker.processOne();
    admin.update("UPDATE indexing.inbox SET status='pending'");
    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    var pool = java.util.concurrent.Executors.newSingleThreadExecutor();
    try {
      var lock =
          pool.submit(
              () ->
                  tx.execute(
                      status -> {
                        db.queryForMap("SELECT * FROM indexing.inbox FOR UPDATE");
                        entered.countDown();
                        try {
                          release.await(5, java.util.concurrent.TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                          throw new RuntimeException(e);
                        }
                        return true;
                      }));
      assertThat(entered.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      assertThat(ack.sweep()).isEqualTo(new ReceiptAcknowledgements.Batch(1, 0));
      release.countDown();
      lock.get(10, java.util.concurrent.TimeUnit.SECONDS);
      assertThat(ack.sweep()).isEqualTo(new ReceiptAcknowledgements.Batch(0, 0));
      assertThat(ack.sweep()).isEqualTo(new ReceiptAcknowledgements.Batch(1, 1));
      assertThat(
              db.queryForObject(
                  "SELECT has_table_privilege(current_user,'indexing.receipt_ack_cursor','DELETE')",
                  Boolean.class))
          .isFalse();
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }
}
