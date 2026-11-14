package com.jasato.search;

import java.util.*;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

/**
 * DB-authoritative generations. Every remote mutation is physical, except the durable alias
 * coordinator.
 */
@Component
@Profile("!migrate")
public class Generations {
  private final JdbcTemplate db;
  private final TransactionTemplate tx;
  private final VectorIndex vectors;
  private final Reconciliation reconcile;
  private final EmbeddingModel embeddings;
  private final boolean enabled;

  public Generations(
      JdbcTemplate db,
      TransactionTemplate tx,
      VectorIndex vectors,
      Reconciliation reconcile,
      EmbeddingModel embeddings,
      @Value("${index.enabled:true}") boolean enabled) {
    this.db = db;
    this.tx = tx;
    this.vectors = vectors;
    this.reconcile = reconcile;
    this.embeddings = embeddings;
    this.enabled = enabled;
  }

  public record Request(String kind, UUID target, String template) {}

  public Map<String, Object> submit(UUID requestId, Request request) {
    if (requestId == null
        || request == null
        || !Set.of("rebuild", "activate", "rollback", "abort", "prune", "recover")
            .contains(String.valueOf(request.kind())))
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    boolean rebuild = request.kind().equals("rebuild");
    if (rebuild
        ? request.target() != null
            || !Set.of("v2", "v3").contains(String.valueOf(request.template()))
        : request.target() == null || request.template() != null)
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    UUID target = rebuild ? requestId : request.target();
    return tx.execute(
        s -> {
          MaintenanceFence.exclusive(db);
          var previous =
              db.queryForList("SELECT * FROM indexing.generation_operations WHERE id=?", requestId);
          if (!previous.isEmpty()) {
            var p = previous.getFirst();
            if (!p.get("kind").equals(request.kind())
                || !p.get("target_id").equals(target)
                || !Objects.equals(p.get("template_revision"), request.template()))
              throw new ResponseStatusException(HttpStatus.CONFLICT);
            return operation(requestId);
          }
          if (!request.kind().equals("recover")) MaintenanceFence.open(db);
          if (db.queryForObject(
                  "SELECT count(*) FROM indexing.generation_operations", Integer.class)
              >= 10000) throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS);
          if (rebuild) {
            var physical = vectors.collections();
            var retained =
                db.queryForList(
                    "SELECT collection FROM indexing.generations WHERE lifecycle<>'pruned'",
                    String.class);
            var reservations = new HashSet<>(retained);
            physical.stream().filter(name -> name.startsWith("legacy_")).forEach(reservations::add);
            if (reservations.size() >= 2)
              throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS);

            if (db.queryForObject("SELECT count(*) FROM indexing.generations", Integer.class) >= 32
                || db.queryForObject(
                        "SELECT count(*) FROM indexing.generations WHERE lifecycle<>'pruned'",
                        Integer.class)
                    >= 2) throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS);
            // Durable membership is committed BEFORE setup and source inventory; live admissions
            // fan out.
            db.update(
                "INSERT INTO indexing.generations(id,collection,model_revision,dimensions,distance,template_revision,query_revision,lifecycle) VALUES(?,?,?,1024,'Cosine',?,'raw-v1','building')",
                target,
                "legacy_gen_" + target.toString().replace("-", ""),
                VectorIndex.MODEL,
                request.template());
          } else {
            var g = Generation.get(db, target);
            String lifecycle = lifecycle(target);
            if (request.kind().equals("recover")
                && (!Set.of("active", "retired", "building", "validating").contains(lifecycle)
                    || !Boolean.TRUE.equals(
                        db.queryForObject(
                            "SELECT recovery_required FROM indexing.generations WHERE id=?",
                            Boolean.class,
                            target)))) throw new ResponseStatusException(HttpStatus.CONFLICT);
            if (request.kind().equals("activate") && !lifecycle.equals("validating")
                || request.kind().equals("rollback") && !lifecycle.equals("retired")
                || request.kind().equals("abort")
                    && !Set.of("building", "validating").contains(lifecycle)
                || request.kind().equals("prune")
                    && !Set.of("retired", "aborted").contains(lifecycle))
              throw new ResponseStatusException(HttpStatus.CONFLICT);
            if (db.queryForObject(
                        "SELECT count(*) FROM indexing.generation_operations WHERE target_id=? AND phase NOT IN ('complete','failed') AND (? <> 'recover' OR kind='recover')",
                        Integer.class,
                        target,
                        request.kind())
                    > 0
                && !request.kind().equals("abort"))
              throw new ResponseStatusException(HttpStatus.CONFLICT);
            if (Set.of("abort", "prune").contains(request.kind())) {
              if (g.id().equals(Generation.active(db).id())
                  || g.collection().equals(vectors.alias())
                  || db.queryForObject(
                          "SELECT count(*) FROM indexing.generation_intents WHERE status='pending' AND (target_id=? OR from_id=?)",
                          Integer.class,
                          target,
                          target)
                      > 0) throw new ResponseStatusException(HttpStatus.CONFLICT);
              db.update(
                  "UPDATE indexing.generations SET lifecycle=? WHERE id=?",
                  request.kind().equals("abort") ? "aborted" : "pruning",
                  target);
              db.update(
                  "UPDATE indexing.repairs SET status='failed',outcome='generation_stopped' WHERE generation_id=? AND status='pending'",
                  target);
              db.update(
                  "UPDATE indexing.reconcile_runs SET phase='expired',last_error='generation_stopped' WHERE generation_id=? AND phase IN ('inventory','physical','draining')",
                  target);
              db.update(
                  "UPDATE indexing.generation_operations SET phase='complete',last_error='generation_aborted' WHERE target_id=? AND phase NOT IN ('complete','failed')",
                  target);
            }
          }
          db.update(
              "INSERT INTO indexing.generation_operations(id,kind,target_id,template_revision) VALUES(?,?,?,?)",
              requestId,
              request.kind(),
              target,
              request.template());
          return operation(requestId);
        });
  }

  public Map<String, Object> operation(UUID id) {
    var rows = db.queryForList("SELECT * FROM indexing.generation_operations WHERE id=?", id);
    if (rows.isEmpty()) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
    return rows.getFirst();
  }

  public Map<String, Object> status() {
    return Map.of(
        "control",
        db.queryForMap("SELECT * FROM indexing.generation_control"),
        "generations",
        db.queryForList("SELECT * FROM indexing.generations ORDER BY created_at"),
        "work",
        db.queryForList(
            "SELECT generation_id,status,count(*) AS count FROM indexing.generation_state GROUP BY generation_id,status"),
        "operations",
        db.queryForList(
            "SELECT * FROM indexing.generation_operations ORDER BY created_at DESC LIMIT 32"));
  }

  @Scheduled(fixedDelay = 500)
  public void scheduled() {
    if (!enabled) return;
    try {
      advance();
    } catch (RuntimeException unavailable) {
      try {
        db.update(
            "UPDATE indexing.generation_intents SET attempts=least(attempts+1,1000000),last_error='dependency_or_contract_failure' WHERE status='pending'");
      } catch (RuntimeException dbUnavailable) {
        /* Durable pending work survives. */
      }
    }
  }

  public void advance() {
    inspectMissing();
    // Setup holds a shared fence against concurrent lifecycle changes. A timed-out remote
    // create may still arrive late; no worker ever recreates a collection.
    tx.executeWithoutResult(
        s -> {
          var setup =
              db.queryForList(
                  "SELECT id FROM indexing.generations WHERE NOT collection_ready AND lifecycle IN ('active','building','validating','retired') AND (NOT (SELECT gated FROM indexing.generation_control) OR EXISTS(SELECT 1 FROM indexing.generation_operations o WHERE o.target_id=indexing.generations.id AND o.kind='recover' AND o.phase IN ('pending','validating'))) ORDER BY created_at LIMIT 1",
                  UUID.class);
          if (!setup.isEmpty()) {
            var g = Generation.get(db, setup.getFirst());
            MaintenanceFence.recovery(db, g.id());
            if (db.queryForObject(
                    "SELECT count(*) FROM indexing.generations WHERE id=? AND NOT collection_ready AND lifecycle IN ('active','building','validating','retired')",
                    Integer.class,
                    g.id())
                != 1) return;
            verifyModel();
            vectors.setup(g);
            db.update("UPDATE indexing.generations SET collection_ready=true WHERE id=?", g.id());
          }
        });
    detectDrift();
    resume();
    cleanPruned();
    var jobs =
        db.queryForList(
            "SELECT id FROM indexing.generation_operations WHERE phase IN ('pending','validating') AND retry_at<=now() AND (NOT (SELECT gated FROM indexing.generation_control) OR kind='recover') ORDER BY retry_at,created_at LIMIT 1",
            UUID.class);
    if (jobs.isEmpty()) return;
    UUID id = jobs.getFirst();
    try {
      advanceOperation(id);
    } catch (RuntimeException unavailable) {
      db.update(
          "UPDATE indexing.generation_operations SET attempts=least(attempts+1,1000000),last_error='dependency_or_contract_failure',retry_at=now()+interval '32 seconds' WHERE id=?",
          id);
      throw unavailable;
    }
  }

  private void inspectMissing() {
    tx.executeWithoutResult(
        s -> {
          MaintenanceFence.exclusive(db);
          for (var row :
              db.queryForList(
                  "SELECT id,collection_ready,lifecycle,validation_run FROM indexing.generations WHERE lifecycle IN ('active','building','validating','retired') ORDER BY created_at")) {
            UUID id = (UUID) row.get("id");
            boolean expected =
                Boolean.TRUE.equals(row.get("collection_ready"))
                    || Set.of("active", "retired").contains(row.get("lifecycle"))
                    || row.get("validation_run") != null;
            if (!expected
                || (!Boolean.TRUE.equals(row.get("collection_ready"))
                    && MaintenanceFence.recovering(db, id))) continue;
            var g = Generation.get(db, id);
            if (vectors.exists(g))
              continue; // Only explicit 404 means loss; outages never invalidate state.
            db.update(
                "UPDATE indexing.generations SET collection_ready=false,validation_run=NULL,recovery_required=true WHERE id=?",
                id);
            db.update(
                "UPDATE indexing.reconcile_runs SET phase='expired',last_error='physical_collection_lost' WHERE generation_id=? AND phase IN ('inventory','physical','draining')",
                id);
            db.update(
                "UPDATE indexing.generation_operations SET run_id=NULL,phase='pending',last_error='physical_collection_lost',retry_at=now() WHERE target_id=? AND kind IN ('rebuild','rollback','recover') AND phase IN ('pending','validating')",
                id);
            if (!MaintenanceFence.recovering(db, id)) {
              if (db.queryForObject(
                      "SELECT count(*) FROM indexing.generation_operations", Integer.class)
                  >= 10000) throw new IllegalStateException("Recovery audit capacity reached");
              db.update(
                  "INSERT INTO indexing.generation_operations(id,kind,target_id,last_error) VALUES(?,'recover',?,'physical_collection_lost')",
                  UUID.randomUUID(),
                  id);
            }
            var control = db.queryForMap("SELECT * FROM indexing.generation_control");
            if (id.equals(control.get("active_id")) && !Boolean.TRUE.equals(control.get("gated")))
              persistIntent(UUID.randomUUID(), "repair", id, id);
            return;
          }
        });
  }

  private void cleanPruned() {
    tx.executeWithoutResult(
        s -> {
          MaintenanceFence.exclusive(db);
          if (Boolean.TRUE.equals(
              db.queryForObject("SELECT gated FROM indexing.generation_control", Boolean.class)))
            return;
          var physical = vectors.collections();
          for (UUID id :
              db.queryForList(
                  "SELECT id FROM indexing.generations WHERE lifecycle='pruned' ORDER BY created_at",
                  UUID.class)) {
            var g = Generation.get(db, id);
            if (physical.contains(g.collection())) {
              if (g.collection().equals(vectors.alias()))
                throw new IllegalStateException("Pruned alias drift");
              vectors.drop(g);
              return;
            }
          }
        });
  }

  private void advanceOperation(UUID id) {
    // Short coordinator transaction; inventory and physical scans are advanced by Reconciliation.
    tx.executeWithoutResult(
        s -> {
          MaintenanceFence.exclusive(db);
          var op = operation(id);
          if (!op.get("kind").equals("recover")) MaintenanceFence.open(db);
          if (Set.of("complete", "failed").contains(op.get("phase"))) return;
          db.update(
              "UPDATE indexing.generation_operations SET retry_at=now()+interval '1 second' WHERE id=?",
              id);
          UUID target = (UUID) op.get("target_id");
          var g = Generation.get(db, target);
          String kind = (String) op.get("kind");
          if (kind.equals("abort")) {
            complete(id);
            return;
          }
          if (kind.equals("prune")) {
            if (g.collection().equals(vectors.alias()))
              throw new IllegalStateException("Prune alias reference");
            vectors.drop(g);
            if (vectors.exists(g)) throw new IllegalStateException("Prune unconfirmed");
            db.update(
                "UPDATE indexing.generations SET lifecycle='pruned',collection_ready=false WHERE id=?",
                target);
            complete(id);
            return;
          }
          if (!Boolean.TRUE.equals(
              db.queryForObject(
                  "SELECT collection_ready FROM indexing.generations WHERE id=?",
                  Boolean.class,
                  target))) return;
          if (Set.of("rebuild", "rollback", "recover").contains(kind)) {
            if (op.get("run_id") == null) {
              UUID run = reconcile.start(target, !kind.equals("rollback"), kind.equals("recover"));
              db.update(
                  "UPDATE indexing.generation_operations SET phase='validating',run_id=? WHERE id=?",
                  run,
                  id);
              db.update("UPDATE indexing.generations SET validation_run=? WHERE id=?", run, target);
              if (kind.equals("recover"))
                db.update(
                    "UPDATE indexing.generation_operations SET run_id=?,phase='validating' WHERE target_id=? AND kind IN ('rebuild','rollback') AND phase IN ('pending','validating')",
                    run,
                    target);
              if (kind.equals("rebuild"))
                db.update(
                    "UPDATE indexing.generations SET lifecycle='validating' WHERE id=?", target);
              return;
            }
          }
          UUID run =
              kind.equals("activate")
                  ? db.queryForObject(
                      "SELECT validation_run FROM indexing.generations WHERE id=?",
                      UUID.class,
                      target)
                  : (UUID) op.get("run_id");
          if (run == null) return;
          String phase =
              db.queryForObject(
                  "SELECT phase FROM indexing.reconcile_runs WHERE id=?", String.class, run);
          if (Set.of("expired", "capacity_exceeded").contains(phase)) {
            db.update(
                "UPDATE indexing.generation_operations SET phase='failed',last_error=? WHERE id=?",
                phase,
                id);
            return;
          }
          if (!phase.equals("complete")) return;
          if (Boolean.TRUE.equals(
              db.queryForObject(
                  "SELECT EXISTS(SELECT 1 FROM indexing.generation_state WHERE generation_id=? AND status<>'applied')",
                  Boolean.class,
                  target))) return;
          if (kind.equals("rebuild") || kind.equals("recover")) {
            if (kind.equals("recover")) {
              verifyModel();
              vectors.verify(g);
              db.update(
                  "UPDATE indexing.generations SET recovery_required=false WHERE id=?", target);
            }
            complete(id);
            return;
          }
          verifyModel();
          vectors.verify(g);
          // This proves admitted-work drain + validated snapshot, never a source/Kafka watermark.
          persistIntent(id, kind, Generation.active(db).id(), target);
          db.update(
              "UPDATE indexing.generation_operations SET phase='switch_pending' WHERE id=?", id);
        });
    resume();
  }

  void detectDrift() {
    tx.executeWithoutResult(
        s -> {
          MaintenanceFence.exclusive(db);
          if (Boolean.TRUE.equals(
              db.queryForObject("SELECT gated FROM indexing.generation_control", Boolean.class)))
            return;
          var g = Generation.active(db);
          if (!Boolean.TRUE.equals(
              db.queryForObject(
                  "SELECT collection_ready FROM indexing.generations WHERE id=?",
                  Boolean.class,
                  g.id()))) return;
          String actual = vectors.alias();
          if (!g.collection().equals(actual))
            persistIntent(
                UUID.randomUUID(), actual == null ? "bootstrap" : "repair", g.id(), g.id());
        });
  }

  private void persistIntent(UUID id, String kind, UUID from, UUID target) {
    long revision =
        db.queryForObject("SELECT revision FROM indexing.generation_control", Long.class) + 1;
    if (db.queryForObject("SELECT count(*) FROM indexing.generation_intents", Integer.class)
        >= 10000) throw new IllegalStateException("Intent audit capacity reached");
    db.update(
        "INSERT INTO indexing.generation_intents(id,kind,from_id,target_id,revision) VALUES(?,?,?,?,?)",
        id,
        kind,
        from,
        target,
        revision);
    db.update(
        "UPDATE indexing.generation_control SET gated=true,intent_id=?,revision=?", id, revision);
  }

  public void resume() {
    tx.executeWithoutResult(
        s -> {
          MaintenanceFence.exclusive(db);
          var control = db.queryForMap("SELECT * FROM indexing.generation_control");
          if (!Boolean.TRUE.equals(control.get("gated"))) return;
          var intent =
              db.queryForMap(
                  "SELECT * FROM indexing.generation_intents WHERE id=?", control.get("intent_id"));
          var target = Generation.get(db, (UUID) intent.get("target_id"));
          var previous = Generation.get(db, (UUID) intent.get("from_id"));
          if (Boolean.TRUE.equals(
                  db.queryForObject(
                      "SELECT recovery_required FROM indexing.generations WHERE id=?",
                      Boolean.class,
                      target.id()))
              || !Boolean.TRUE.equals(
                  db.queryForObject(
                      "SELECT collection_ready FROM indexing.generations WHERE id=?",
                      Boolean.class,
                      target.id()))) return;
          verifyModel();
          vectors.verify(target);
          String actual = vectors.alias();
          if (!target.collection().equals(actual)) {
            boolean repair = Set.of("repair", "bootstrap").contains(intent.get("kind"));
            if (actual != null
                && !(repair
                    ? db.queryForObject(
                            "SELECT count(*) FROM indexing.generations WHERE collection=?",
                            Integer.class,
                            actual)
                        == 1
                    : previous.collection().equals(actual)))
              throw new IllegalStateException("Unexpected alias target");
            vectors.switchAlias(actual, target);
            if (!target.collection().equals(vectors.alias()))
              throw new IllegalStateException("Alias change unconfirmed");
          }
          db.update(
              "UPDATE indexing.generations SET lifecycle='retired' WHERE lifecycle='active' AND id<>?",
              target.id());
          db.update("UPDATE indexing.generations SET lifecycle='active' WHERE id=?", target.id());
          db.update(
              "UPDATE indexing.generation_control SET active_id=?,gated=false WHERE singleton",
              target.id());
          db.update(
              "UPDATE indexing.generation_intents SET status='complete',last_error=NULL WHERE id=?",
              intent.get("id"));
          db.update(
              "UPDATE indexing.generation_operations SET phase='complete',last_error=NULL WHERE id=?",
              intent.get("id"));
        });
  }

  public <T> T read(java.util.function.Function<Generation, T> operation) {
    try {
      return tx.execute(
          s -> {
            MaintenanceFence.shared(db);
            var g = Generation.active(db);
            if (Boolean.TRUE.equals(
                db.queryForObject(
                    "SELECT recovery_required FROM indexing.generations WHERE id=?",
                    Boolean.class,
                    g.id()))) throw new IllegalStateException("Active generation recovering");
            if (!g.collection().equals(vectors.alias()))
              throw new IllegalStateException("Alias drift");
            verifyModel();
            T result = operation.apply(g);
            if (!g.collection().equals(vectors.alias()))
              throw new IllegalStateException("Alias drift");
            return result;
          });
    } catch (RuntimeException unavailable) {
      // Shared fence is released before acquiring exclusive. Persist latest DB-target repair
      // intent.
      try {
        detectDrift();
      } catch (RuntimeException dependency) {
        /* Fail closed; scheduled coordinator retries. */
      }
      throw unavailable;
    }
  }

  private void verifyModel() {
    if (embeddings instanceof VerifiedEmbeddings verified) verified.verify();
  }

  private String lifecycle(UUID id) {
    return db.queryForObject(
        "SELECT lifecycle FROM indexing.generations WHERE id=?", String.class, id);
  }

  private void complete(UUID id) {
    db.update(
        "UPDATE indexing.generation_operations SET phase='complete',last_error=NULL WHERE id=?",
        id);
  }
}
