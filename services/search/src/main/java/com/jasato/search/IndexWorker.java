package com.jasato.search;

import java.util.UUID;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
@Profile("!migrate")
public class IndexWorker {
  private final JdbcTemplate db;
  private final TransactionTemplate tx;
  private final SourceClient source;
  private final VectorIndex vectors;
  private final EmbeddingModel embeddings;
  private final boolean enabled;

  @org.springframework.beans.factory.annotation.Autowired(required = false)
  private io.opentelemetry.api.OpenTelemetry telemetry;

  public IndexWorker(
      JdbcTemplate db,
      TransactionTemplate tx,
      SourceClient source,
      VectorIndex vectors,
      EmbeddingModel embeddings,
      @Value("${index.enabled:true}") boolean enabled) {
    this.db = db;
    this.tx = tx;
    this.source = source;
    this.vectors = vectors;
    this.embeddings = embeddings;
    this.enabled = enabled;
  }

  public void scheduled() {
    scheduled(false);
  }

  void scheduled(boolean preferActive) {
    if (enabled)
      try {
        HttpBudget.call(() -> processWithinBudget(preferActive));
      } catch (RuntimeException unavailable) {
        /* Database outage: no acknowledgement; next bounded tick retries. */
      }
  }

  public boolean processOne() {
    return HttpBudget.call(() -> processWithinBudget(false));
  }

  private boolean processWithinBudget(boolean preferActive) {
    return Boolean.TRUE.equals(
        tx.execute(
            status -> {
              MaintenanceFence.lockShared(db);
              var candidates = claim(preferActive);
              if (preferActive && candidates.isEmpty()) candidates = claim(false);
              if (candidates.isEmpty()) return false;
              var candidate = candidates.getFirst();
              UUID tenant = (UUID) candidate.get("tenant_id"),
                  id = (UUID) candidate.get("aggregate_id"),
                  generation = (UUID) candidate.get("generation_id");
              String type = (String) candidate.get("aggregate_type");
              var rows =
                  db.queryForList(
                      "SELECT * FROM indexing.generation_state WHERE generation_id=? AND tenant_id=? AND aggregate_type=? AND aggregate_id=? AND status='pending' AND retry_at<=now() FOR UPDATE",
                      generation,
                      tenant,
                      type,
                      id);
              if (rows.isEmpty()) return false;
              var row = rows.getFirst();
              long desired = ((Number) row.get("desired_version")).longValue();
              try {
                var traces =
                    telemetry == null
                        ? java.util.List.<String>of()
                        : db.queryForList(
                            "SELECT traceparent FROM indexing.inbox WHERE tenant_id=? AND aggregate_type=? AND aggregate_id=? AND status='pending' AND traceparent IS NOT NULL AND aggregate_version<=? ORDER BY aggregate_version DESC LIMIT 1",
                            String.class,
                            tenant,
                            type,
                            id,
                            desired);
                TraceContext.run(
                    telemetry,
                    traces.isEmpty() ? null : traces.getFirst(),
                    "index.apply",
                    () ->
                        applyCurrent(
                            Generation.get(db, generation), tenant, type, id, desired, false));
              } catch (RuntimeException failed) {
                int attempts = Math.min(1000000, ((Number) row.get("attempts")).intValue() + 1);
                boolean permanent = failed instanceof PermanentIndexException;
                String state = permanent && attempts >= 5 ? "quarantined" : "pending";
                String reason = permanent ? "invalid_projection" : "dependency_unavailable";
                db.update(
                    "UPDATE indexing.generation_state SET attempts=?,retry_at=now()+(? * interval '1 second'),status=?,last_error=?,updated_at=now() WHERE generation_id=? AND tenant_id=? AND aggregate_type=? AND aggregate_id=?",
                    attempts,
                    Math.min(60, 1 << Math.min(attempts, 5)),
                    state,
                    reason,
                    generation,
                    tenant,
                    type,
                    id);
                mirror(generation, tenant, type, id);
              }
              return true;
            }));
  }

  // Select and lock the next free entity in the same statement, including all its generations.
  private java.util.List<java.util.Map<String, Object>> claim(boolean activeOnly) {
    return db.queryForList(
        """
                      SELECT s.tenant_id,s.aggregate_type,s.aggregate_id,s.generation_id
                      FROM indexing.generation_state s
                      JOIN indexing.generations g ON g.id=s.generation_id
                      JOIN indexing.state a USING (tenant_id,aggregate_type,aggregate_id)
                      WHERE s.status='pending' AND s.retry_at<=now() AND g.collection_ready
                        AND (NOT ? OR g.lifecycle='active')
                        AND g.lifecycle IN ('active','building','validating','retired')
                        AND (NOT (SELECT gated FROM indexing.generation_control)
                             OR EXISTS (SELECT 1 FROM indexing.generation_operations o
                                        WHERE o.target_id=g.id AND o.kind='recover'
                                          AND o.phase IN ('pending','validating')))
                      ORDER BY s.retry_at,s.updated_at,s.generation_id
                      LIMIT 1 FOR UPDATE OF a SKIP LOCKED
                      """,
        activeOnly);
  }

  // Caller holds maintenance fence, then the same state row lock as normal indexing.
  void applyCurrent(UUID tenant, String type, UUID id, long desired, boolean inspect) {
    applyCurrent(Generation.active(db), tenant, type, id, desired, inspect);
  }

  void applyCurrent(
      Generation g, UUID tenant, String type, UUID id, long desired, boolean inspect) {
    HttpBudget.run(() -> applyWithinBudget(g, tenant, type, id, desired, inspect));
  }

  private void applyWithinBudget(
      Generation g, UUID tenant, String type, UUID id, long desired, boolean inspect) {
    db.update(
        "INSERT INTO indexing.generation_state(generation_id,tenant_id,aggregate_type,aggregate_id,desired_version) VALUES(?,?,?,?,?) ON CONFLICT DO NOTHING",
        g.id(),
        tenant,
        type,
        id,
        desired);
    var previous =
        db.queryForMap(
            "SELECT * FROM indexing.generation_state WHERE generation_id=? AND tenant_id=? AND aggregate_type=? AND aggregate_id=? FOR UPDATE",
            g.id(),
            tenant,
            type,
            id);
    Projection projection = type.equals("customer") ? null : source.get(tenant, type, id);
    if (projection != null
        && (!projection.tenantId().equals(tenant)
            || !projection.id().equals(id)
            || !projection.type().equals(type)
            || projection.version() < desired))
      throw new PermanentIndexException("Source projection not current");
    long applied = projection == null ? desired : projection.version();
    boolean deleted = projection == null || projection.deleted();
    int advanced =
        db.update(
            "UPDATE indexing.state SET desired_version=? WHERE tenant_id=? AND aggregate_type=? AND aggregate_id=? AND desired_version<?",
            applied,
            tenant,
            type,
            id,
            applied);
    if (advanced > 0) Generation.desire(db, tenant, type, id, applied);
    String hash = null;
    Integer variant = null;
    if (!deleted) {
      if (g.template().equals("v3")) {
        // The nested model budget includes all manifest checks/variants. The shared 30s
        // full-response HTTP deadline also covers source and physical repair/write/delete;
        // the 45s database transaction retains time for SQL and acknowledgement.
        long deadline =
            HttpBudget.deadline(System.nanoTime() + java.time.Duration.ofSeconds(15).toNanos());
        Integer stored = (Integer) previous.get("document_variant");
        boolean same =
            ((Number) previous.get("applied_version")).longValue() == applied && stored != null;
        BoundedDocument document = BoundedDocument.render(projection, same ? stored : 0);
        if (same && !document.hash().equals(previous.get("content_hash")))
          throw new PermanentIndexException("Source changed without version change");
        if (!inspect
            || !same
            || !vectors.matches(g, projection, document.hash(), document.variant())) {
          for (int attempt = document.variant(); ; attempt++) {
            document = BoundedDocument.render(projection, attempt);
            try {
              float[] vector =
                  embeddings instanceof VerifiedEmbeddings verified
                      ? verified.embedDocument(document.content(), deadline)
                      : embeddings.embed(document.content());
              vectors.upsert(g, projection, vector, document);
              break;
            } catch (VerifiedEmbeddings.ContextTooLong length) {
              if (same || attempt == 2)
                throw new IllegalStateException("Pinned model rejected bounded document", length);
            }
          }
        }
        hash = document.hash();
        variant = document.variant();
      } else {
        String content = g.document(projection);
        hash = Hashes.sha256(content);
        if (!inspect || !vectors.matches(g, projection, hash))
          vectors.upsert(g, projection, embeddings.embed(content));
      }
    }
    // Versioned IDs make late remote writes harmless to newer points; source-side
    // validation
    // hides any stale remnants until reconciliation removes them. Never delete future
    // versions.
    vectors.deleteThrough(g, tenant, type, id, applied, deleted);
    db.update(
        "UPDATE indexing.generation_state SET applied_version=?,desired_version=greatest(desired_version,?),deleted=?,content_hash=?,document_variant=?,attempts=0,status='applied',last_error=NULL,updated_at=now() WHERE generation_id=? AND tenant_id=? AND aggregate_type=? AND aggregate_id=?",
        applied,
        applied,
        deleted,
        hash,
        variant,
        g.id(),
        tenant,
        type,
        id);
    mirror(g.id(), tenant, type, id);
    if (!g.id().equals(Generation.active(db).id())) return;
    db.update(
        "UPDATE indexing.inbox SET status='done',completed_at=clock_timestamp() WHERE tenant_id=? AND aggregate_type=? AND aggregate_id=? AND aggregate_version<=? AND status='pending'",
        tenant,
        type,
        id,
        applied);
  }

  private void mirror(UUID generation, UUID tenant, String type, UUID id) {
    db.update(
        "UPDATE indexing.state a SET applied_version=s.applied_version,deleted=s.deleted,content_hash=s.content_hash,attempts=s.attempts,retry_at=s.retry_at,status=s.status,last_error=s.last_error,updated_at=s.updated_at FROM indexing.generation_state s,indexing.generation_control c WHERE s.generation_id=c.active_id AND s.generation_id=? AND s.tenant_id=? AND s.aggregate_type=? AND s.aggregate_id=? AND a.tenant_id=s.tenant_id AND a.aggregate_type=s.aggregate_type AND a.aggregate_id=s.aggregate_id",
        generation,
        tenant,
        type,
        id);
  }
}
