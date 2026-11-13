package com.jasato.search;

import com.fasterxml.jackson.databind.*;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.client.HttpClientErrorException;

@Component
@Profile("!migrate")
public class Reconciliation {
  private final JdbcTemplate db;
  private final TransactionTemplate tx;
  private final SourceClient source;
  private final VectorIndex vectors;
  private final IndexWorker worker;
  private final ObjectMapper json;
  private final boolean enabled;

  public Reconciliation(
      JdbcTemplate db,
      TransactionTemplate tx,
      SourceClient source,
      VectorIndex vectors,
      IndexWorker worker,
      ObjectMapper json,
      @Value("${index.enabled:true}") boolean enabled) {
    this.db = db;
    this.tx = tx;
    this.source = source;
    this.vectors = vectors;
    this.worker = worker;
    this.json = json;
    this.enabled = enabled;
  }

  public UUID start() {
    return tx.execute(
        s -> {
          db.execute("SELECT pg_advisory_xact_lock(7410293)");
          var active =
              db.queryForList(
                  "SELECT id FROM indexing.reconcile_runs WHERE phase IN ('inventory','physical','draining')",
                  UUID.class);
          if (!active.isEmpty()) return active.getFirst();
          if (db.queryForObject("SELECT count(*) FROM indexing.reconcile_runs", Integer.class)
              >= 10000)
            throw new org.springframework.web.server.ResponseStatusException(
                org.springframework.http.HttpStatus.TOO_MANY_REQUESTS,
                "Reconciliation audit capacity reached");
          UUID id = UUID.randomUUID();
          db.update("INSERT INTO indexing.reconcile_runs(id) VALUES(?)", id);
          return id;
        });
  }

  public String startBackfill(UUID id) {
    return tx.execute(
        s -> {
          db.execute("SELECT pg_advisory_xact_lock(7410293)");
          var existing =
              db.queryForList(
                  "SELECT force_embeddings FROM indexing.reconcile_runs WHERE id=?", id);
          if (!existing.isEmpty())
            return Boolean.TRUE.equals(existing.getFirst().get("force_embeddings"))
                ? "started"
                : "request_conflict";
          if (db.queryForObject(
                  "SELECT count(*) FROM indexing.reconcile_runs WHERE phase IN ('inventory','physical','draining')",
                  Integer.class)
              > 0) return "waiting_for_inventory";
          if (db.queryForObject("SELECT count(*) FROM indexing.reconcile_runs", Integer.class)
              >= 10000) return "capacity_exceeded";
          db.update("INSERT INTO indexing.reconcile_runs(id,force_embeddings) VALUES(?,true)", id);
          return "started";
        });
  }

  public Map<String, Object> status(UUID id) {
    var rows = db.queryForList("SELECT * FROM indexing.reconcile_runs WHERE id=?", id);
    if (rows.isEmpty())
      throw new org.springframework.web.server.ResponseStatusException(
          org.springframework.http.HttpStatus.NOT_FOUND);
    var result = new HashMap<>(rows.getFirst());
    result.put(
        "repairs",
        db.queryForList(
            "SELECT status,outcome,count(*) AS count FROM indexing.repairs WHERE run_id=? GROUP BY status,outcome",
            id));
    return result;
  }

  @Scheduled(fixedDelay = 250)
  public void scheduled() {
    if (!enabled) return;
    try {
      advance();
    } catch (RuntimeException unavailable) {
      try {
        db.update(
            "UPDATE indexing.reconcile_runs SET last_error='dependency_or_contract_failure',attempts=least(attempts+1,1000000),retry_at=now()+interval '32 seconds' WHERE phase IN ('inventory','physical','draining')");
      } catch (RuntimeException databaseUnavailable) {
        /* No acknowledgement; retry next tick. */
      }
    }
    try {
      repairOne();
    } catch (RuntimeException unavailable) {
      /* Failed transaction retains work. */
    }
  }

  public boolean advance() {
    return Boolean.TRUE.equals(
        tx.execute(
            s -> {
              MaintenanceFence.shared(db);
              var rows =
                  db.queryForList(
                      "SELECT * FROM indexing.reconcile_runs WHERE phase IN ('inventory','physical','draining') AND retry_at<=now() ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED");
              if (rows.isEmpty()) return false;
              var run = rows.getFirst();
              UUID id = (UUID) run.get("id");
              String phase = (String) run.get("phase");
              if (phase.equals("inventory")) {
                try {
                  // Idempotent source run ID closes crash window between remote creation and local
                  // acknowledgement.
                  source.inventory(id);
                  long cursor = ((Number) run.get("inventory_cursor")).longValue();
                  var page = source.inventoryPage(id, cursor);
                  if (page == null
                      || !page.path("item_count").isIntegralNumber()
                      || page.path("item_count").asLong() < 0
                      || page.path("item_count").asLong() > 100000
                      || !page.path("run_id").asText().equals(id.toString())
                      || !page.path("items").isArray()
                      || page.path("items").size() > 100)
                    throw new IllegalStateException("Invalid inventory page");
                  if (page.path("items").isEmpty() && cursor != page.path("item_count").asLong())
                    throw new IllegalStateException("Incomplete inventory page");
                  if (!capacity(id, page.path("items").size())) return true;
                  for (var item : page.path("items")) {
                    long next = item.path("position").asLong();
                    if (next != cursor + 1
                        || item.path("aggregate_version").asLong() < 1
                        || !Set.of("product", "order", "customer")
                            .contains(item.path("aggregate_type").asText()))
                      throw new IllegalStateException("Invalid inventory entry");
                    db.update(
                        "INSERT INTO indexing.repairs(id,run_id,tenant_id,aggregate_type,aggregate_id,source_version,force_embeddings) VALUES(?,?,?,?,?,?,?)",
                        UUID.randomUUID(),
                        id,
                        UUID.fromString(item.path("tenant_id").asText()),
                        item.path("aggregate_type").asText(),
                        UUID.fromString(item.path("aggregate_id").asText()),
                        item.path("aggregate_version").asLong(),
                        run.get("force_embeddings"));
                    cursor = next;
                  }
                  db.update(
                      "UPDATE indexing.reconcile_runs SET inventory_cursor=?,phase=?,last_error=NULL,updated_at=now() WHERE id=?",
                      cursor,
                      page.path("items").isEmpty() ? "physical" : "inventory",
                      id);
                } catch (HttpClientErrorException.Gone expired) {
                  db.update(
                      "UPDATE indexing.reconcile_runs SET phase='expired',last_error='source_inventory_expired',updated_at=now() WHERE id=?",
                      id);
                }
              } else if (phase.equals("physical")) {
                var page = vectors.scroll(parse((String) run.get("point_cursor")));
                if (!capacity(id, page.path("points").size())) return true;
                for (var point : page.path("points"))
                  db.update(
                      "INSERT INTO indexing.repairs(id,run_id,point_id) VALUES(?,?,?)",
                      UUID.randomUUID(),
                      id,
                      point.path("id").toString());
                var next = page.path("next_page_offset");
                db.update(
                    "UPDATE indexing.reconcile_runs SET point_cursor=?,phase=?,updated_at=now() WHERE id=?",
                    next.isNull() || next.isMissingNode() ? null : next.toString(),
                    next.isNull() || next.isMissingNode() ? "draining" : "physical",
                    id);
              } else if (db.queryForObject(
                      "SELECT count(*) FROM indexing.repairs WHERE run_id=? AND status<>'done'",
                      Integer.class,
                      id)
                  == 0) {
                db.update(
                    "UPDATE indexing.reconcile_runs SET phase='complete',updated_at=now() WHERE id=?",
                    id);
              }
              return true;
            }));
  }

  public boolean repairOne() {
    // Read immutable job identity before locking; all effects still happen after fence -> queue ->
    // state.
    var candidates =
        db.queryForList(
            "SELECT id,point_id FROM indexing.repairs WHERE status='pending' AND retry_at<=now() ORDER BY retry_at LIMIT 1");
    if (candidates.isEmpty()) return false;
    var candidate = candidates.getFirst();
    return Boolean.TRUE.equals(
        tx.execute(
            s -> {
              if (candidate.get("point_id") == null) MaintenanceFence.shared(db);
              else MaintenanceFence.exclusive(db);
              var jobs =
                  db.queryForList(
                      "SELECT * FROM indexing.repairs WHERE id=? AND status='pending' AND retry_at<=now() FOR UPDATE SKIP LOCKED",
                      candidate.get("id"));
              if (jobs.isEmpty()) return false;
              var job = jobs.getFirst();
              UUID jobId = (UUID) job.get("id");
              try {
                String outcome = "source_checked";
                if (job.get("point_id") == null) {
                  repairAggregate(
                      (UUID) job.get("tenant_id"),
                      (String) job.get("aggregate_type"),
                      (UUID) job.get("aggregate_id"),
                      ((Number) job.get("source_version")).longValue(),
                      Boolean.TRUE.equals(job.get("force_embeddings")));
                } else outcome = repairPoint(parse((String) job.get("point_id")));
                db.update(
                    "UPDATE indexing.repairs SET status='done',last_error=NULL,outcome=? WHERE id=?",
                    outcome,
                    jobId);
              } catch (RuntimeException failed) {
                int attempts = Math.min(1000000, ((Number) job.get("attempts")).intValue() + 1);
                db.update(
                    "UPDATE indexing.repairs SET attempts=?,last_error=?,retry_at=now()+(32 * interval '1 second') WHERE id=?",
                    attempts,
                    failed instanceof PermanentIndexException
                        ? "invalid_projection"
                        : "dependency_unavailable",
                    jobId);
              }
              return true;
            }));
  }

  private void repairAggregate(UUID tenant, String type, UUID id, long version, boolean force) {
    db.update(
        "INSERT INTO indexing.state(tenant_id,aggregate_type,aggregate_id,desired_version) VALUES(?,?,?,?) ON CONFLICT DO NOTHING",
        tenant,
        type,
        id,
        version);
    var state =
        db.queryForMap(
            "SELECT * FROM indexing.state WHERE tenant_id=? AND aggregate_type=? AND aggregate_id=? FOR UPDATE",
            tenant,
            type,
            id);
    worker.applyCurrent(
        tenant,
        type,
        id,
        Math.max(version, ((Number) state.get("desired_version")).longValue()),
        !force);
  }

  private String repairPoint(JsonNode pointId) {
    var point = vectors.point(pointId);
    if (point == null) return "already_absent";
    var payload = point.path("payload");
    UUID tenant, id;
    String type = payload.path("aggregate_type").asText();
    long version = payload.path("aggregate_version").asLong();
    try {
      tenant = UUID.fromString(payload.path("tenant_id").asText());
      id = UUID.fromString(payload.path("aggregate_id").asText());
      if (!Set.of("product", "order", "customer").contains(type) || version < 1)
        throw new IllegalArgumentException();
    } catch (IllegalArgumentException malformed) {
      vectors.deletePoint(pointId);
      return "malformed_removed";
    }
    db.update(
        "INSERT INTO indexing.state(tenant_id,aggregate_type,aggregate_id,desired_version) VALUES(?,?,?,0) ON CONFLICT DO NOTHING",
        tenant,
        type,
        id);
    var state =
        db.queryForMap(
            "SELECT * FROM indexing.state WHERE tenant_id=? AND aggregate_type=? AND aggregate_id=? FOR UPDATE",
            tenant,
            type,
            id);
    // A 404 is absence; 5xx and transport errors propagate without deleting.
    var current = source.get(tenant, type, id);
    if (current == null) {
      vectors.deletePoint(pointId);
      db.update(
          "UPDATE indexing.state SET applied_version=greatest(applied_version,desired_version),deleted=true,status='applied',content_hash=NULL,updated_at=now() WHERE tenant_id=? AND aggregate_type=? AND aggregate_id=?",
          tenant,
          type,
          id);
      return "orphan_removed";
    }
    if (!current.tenantId().equals(tenant)
        || !current.id().equals(id)
        || !current.type().equals(type))
      throw new PermanentIndexException("Source identity mismatch");
    if (version > current.version())
      return "future_preserved"; // Never remove future points, even when metadata is inconsistent.
    worker.applyCurrent(
        tenant,
        type,
        id,
        Math.max(current.version(), ((Number) state.get("desired_version")).longValue()),
        true);
    // Remove arbitrary IDs, bad model metadata and customer vectors, without deleting the expected
    // repaired point.
    if (current.deleted()
        || type.equals("customer")
        || !pointId.asText().equals(VectorIndex.pointId(current).toString()))
      vectors.deletePoint(pointId);
    return "point_checked";
  }

  private boolean capacity(UUID run, int additional) {
    int total = db.queryForObject("SELECT count(*) FROM indexing.repairs", Integer.class);
    int current =
        db.queryForObject(
            "SELECT count(*) FROM indexing.repairs WHERE run_id=?", Integer.class, run);
    if (total + additional > 1000000 || current + additional > 200000) {
      db.update(
          "UPDATE indexing.reconcile_runs SET phase='capacity_exceeded',last_error='repair_capacity_exceeded',updated_at=now() WHERE id=?",
          run);
      return false;
    }
    return true;
  }

  private JsonNode parse(String value) {
    if (value == null) return null;
    try {
      return json.readTree(value);
    } catch (java.io.IOException invalid) {
      throw new IllegalStateException("Invalid persisted point cursor", invalid);
    }
  }
}
