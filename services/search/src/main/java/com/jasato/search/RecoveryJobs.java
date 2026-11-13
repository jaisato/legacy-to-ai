package com.jasato.search;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@Component
@Profile("!migrate")
public class RecoveryJobs {
  private final JdbcTemplate db;
  private final TransactionTemplate tx;
  private final Reconciliation reconcile;
  private final RetainedNotification retained;
  private final ObjectMapper json;
  private final boolean enabled;

  public RecoveryJobs(
      JdbcTemplate db,
      TransactionTemplate tx,
      Reconciliation reconcile,
      RetainedNotification retained,
      ObjectMapper json,
      @Value("${index.enabled:true}") boolean enabled) {
    this.db = db;
    this.tx = tx;
    this.reconcile = reconcile;
    this.retained = retained;
    this.json = json;
    this.enabled = enabled;
  }

  public record Request(String kind, UUID tenant, String type, UUID aggregate, UUID receipt) {}

  public Map<String, Object> submit(UUID id, Request request) {
    if (request == null
        || !Set.of("backfill", "projection", "notification")
            .contains(String.valueOf(request.kind())))
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    boolean projection = request.kind().equals("projection"),
        notification = request.kind().equals("notification");
    if (projection
        ? (request.tenant() == null
            || request.aggregate() == null
            || !Set.of("product", "order", "customer").contains(String.valueOf(request.type()))
            || request.receipt() != null)
        : (request.tenant() != null
            || request.aggregate() != null
            || request.type() != null
            || notification != (request.receipt() != null)))
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    String hash =
        Hashes.sha256(
            request.kind()
                + ":"
                + request.tenant()
                + ":"
                + request.type()
                + ":"
                + request.aggregate()
                + ":"
                + request.receipt());
    return tx.execute(
        s -> {
          db.execute("SELECT pg_advisory_xact_lock(7410294)");
          var existing =
              db.queryForList(
                  "SELECT request_hash FROM indexing.recovery_jobs WHERE id=?", String.class, id);
          if (!existing.isEmpty()) {
            if (!existing.getFirst().equals(hash))
              throw new ResponseStatusException(HttpStatus.CONFLICT);
            return status(id);
          }
          if (db.queryForObject("SELECT count(*) FROM indexing.recovery_jobs", Integer.class)
              >= 10000) throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS);
          db.update(
              "INSERT INTO indexing.recovery_jobs(id,request_hash,kind,tenant_id,aggregate_type,aggregate_id,receipt_id) VALUES(?,?,?,?,?,?,?)",
              id,
              hash,
              request.kind(),
              request.tenant(),
              request.type(),
              request.aggregate(),
              request.receipt());
          return status(id);
        });
  }

  public Map<String, Object> status(UUID id) {
    var rows =
        db.queryForList(
            "SELECT id,kind,tenant_id,aggregate_type,aggregate_id,receipt_id,target_version,canonical_event_id,status,outcome,attempts,created_at,updated_at FROM indexing.recovery_jobs WHERE id=?",
            id);
    if (rows.isEmpty()) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
    var result = new HashMap<>(rows.getFirst());
    if ("backfill".equals(result.get("kind"))) {
      var runs =
          db.queryForList(
              "SELECT phase,inventory_cursor,point_cursor,force_embeddings FROM indexing.reconcile_runs WHERE id=?",
              id);
      result.put("progress", runs.isEmpty() ? Map.of() : runs.getFirst());
    }
    return result;
  }

  @Scheduled(fixedDelay = 300)
  public void scheduled() {
    if (enabled)
      try {
        processOne();
      } catch (RuntimeException unavailable) {
        /* Durable pending job survives unavailable DB/rollback. */
      }
  }

  public boolean processOne() {
    return Boolean.TRUE.equals(
        tx.execute(
            s -> {
              MaintenanceFence.shared(db);
              var rows =
                  db.queryForList(
                      "SELECT * FROM indexing.recovery_jobs WHERE status IN ('pending','admitted') AND retry_at<=now() ORDER BY retry_at LIMIT 1 FOR UPDATE SKIP LOCKED");
              if (rows.isEmpty()) return false;
              var job = rows.getFirst();
              UUID id = (UUID) job.get("id");
              try {
                if (job.get("status").equals("admitted")) observe(job);
                else
                  switch ((String) job.get("kind")) {
                    case "backfill" -> {
                      String outcome = reconcile.startBackfill(id);
                      if (outcome.equals("started")) update(id, "admitted", "backfill_running");
                      else if (outcome.equals("waiting_for_inventory")) defer(id, outcome);
                      else update(id, "failed", outcome);
                    }
                    case "projection" -> retryProjection(job);
                    case "notification" -> replay(job);
                    default -> throw new IllegalStateException("Unknown persisted recovery kind");
                  }
              } catch (ResponseStatusException capacity) {
                update(
                    id,
                    "failed",
                    capacity.getStatusCode().value() == 429
                        ? "capacity_exceeded"
                        : "request_conflict");
              } catch (RuntimeException unavailable) {
                defer(id, "dependency_retry");
              }
              return true;
            }));
  }

  private void retryProjection(Map<String, Object> job) {
    UUID id = (UUID) job.get("id");
    db.queryForList(
        "SELECT * FROM indexing.state WHERE tenant_id=? AND aggregate_type=? AND aggregate_id=? FOR UPDATE",
        job.get("tenant_id"),
        job.get("aggregate_type"),
        job.get("aggregate_id"));
    var states =
        db.queryForList(
            "SELECT s.* FROM indexing.generation_state s JOIN indexing.generation_control c ON c.active_id=s.generation_id WHERE tenant_id=? AND aggregate_type=? AND aggregate_id=? FOR UPDATE OF s",
            job.get("tenant_id"),
            job.get("aggregate_type"),
            job.get("aggregate_id"));
    if (states.isEmpty()) {
      update(id, "failed", "projection_not_found");
      return;
    }
    var state = states.getFirst();
    long desired = ((Number) state.get("desired_version")).longValue();
    if (state.get("status").equals("applied")) {
      update(id, "complete", "already_current");
      return;
    }
    db.update(
        "UPDATE indexing.generation_state SET status='pending',attempts=0,retry_at=now(),last_error=NULL WHERE generation_id=(SELECT active_id FROM indexing.generation_control) AND tenant_id=? AND aggregate_type=? AND aggregate_id=?",
        job.get("tenant_id"),
        job.get("aggregate_type"),
        job.get("aggregate_id"));
    db.update("UPDATE indexing.recovery_jobs SET target_version=? WHERE id=?", desired, id);
    update(id, "admitted", "projection_retry_admitted");
  }

  private void replay(Map<String, Object> job) {
    UUID id = (UUID) job.get("id");
    var receipts =
        db.queryForList(
            "SELECT * FROM indexing.inbox WHERE event_id=? AND status='quarantined'",
            job.get("receipt_id"));
    if (receipts.isEmpty()) {
      update(id, "failed", "quarantine_not_found");
      return;
    }
    var receipt = receipts.getFirst();
    var fetched =
        retained.read(
            (String) receipt.get("topic"),
            ((Number) receipt.get("partition_id")).intValue(),
            ((Number) receipt.get("offset_id")).longValue());
    if (fetched.outcome().equals("dependency_retry")) {
      defer(id, "dependency_retry");
      return;
    }
    if (!fetched.outcome().equals("retained")) {
      update(id, "failed", fetched.outcome());
      return;
    }
    var record = fetched.record();
    String hash = Hashes.sha256(String.valueOf(record.value()));
    if (!hash.equals(receipt.get("event_hash"))) {
      update(id, "failed", "hash_mismatch");
      return;
    }
    Notification event;
    try {
      event = Notification.parse(json, record.value(), record.key(), record.topic());
    } catch (Exception invalid) {
      update(id, "failed", "still_invalid");
      return;
    }
    var admitted = EventAdmission.reserve(db, event, hash);
    if (admitted == EventAdmission.Result.COLLISION) {
      update(id, "failed", "event_id_collision");
      return;
    }
    EventAdmission.desire(db, event);
    // Keep original quarantine receipt/hash/location intact; no second inbox row at its unique
    // offset.
    db.update(
        "UPDATE indexing.recovery_jobs SET tenant_id=?,aggregate_type=?,aggregate_id=?,target_version=?,canonical_event_id=? WHERE id=?",
        event.tenantId(),
        event.type(),
        event.id(),
        event.version(),
        event.eventId(),
        id);
    update(
        id,
        "admitted",
        admitted == EventAdmission.Result.SAME ? "already_admitted" : "notification_admitted");
  }

  private void observe(Map<String, Object> job) {
    UUID id = (UUID) job.get("id");
    if (job.get("kind").equals("backfill")) {
      String phase = (String) reconcile.status(id).get("phase");
      if (phase.equals("complete")) update(id, "complete", "backfill_complete");
      else if (Set.of("expired", "capacity_exceeded").contains(phase)) update(id, "failed", phase);
      else waitForWorker(id);
    } else {
      var state =
          db.queryForMap(
              "SELECT applied_version,status FROM indexing.generation_state WHERE generation_id=(SELECT active_id FROM indexing.generation_control) AND tenant_id=? AND aggregate_type=? AND aggregate_id=?",
              job.get("tenant_id"),
              job.get("aggregate_type"),
              job.get("aggregate_id"));
      if (state.get("status").equals("quarantined"))
        update(id, "failed", "projection_quarantined_again");
      else if (state.get("status").equals("applied")
          && ((Number) state.get("applied_version")).longValue()
              >= ((Number) job.get("target_version")).longValue())
        update(id, "complete", "current_source_applied");
      else waitForWorker(id);
    }
  }

  private void update(UUID id, String status, String outcome) {
    db.update(
        "UPDATE indexing.recovery_jobs SET status=?,outcome=?,updated_at=now(),retry_at=now() WHERE id=?",
        status,
        outcome,
        id);
  }

  private void defer(UUID id, String outcome) {
    db.update(
        "UPDATE indexing.recovery_jobs SET outcome=?,attempts=least(attempts+1,1000000),retry_at=now()+interval '32 seconds',updated_at=now() WHERE id=?",
        outcome,
        id);
  }

  private void waitForWorker(UUID id) {
    db.update(
        "UPDATE indexing.recovery_jobs SET retry_at=now()+interval '1 second' WHERE id=?", id);
  }
}
