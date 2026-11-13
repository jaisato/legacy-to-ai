package com.jasato.search;

import java.util.UUID;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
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

  @Scheduled(fixedDelay = 100)
  public void scheduled() {
    if (enabled)
      try {
        processOne();
      } catch (RuntimeException unavailable) {
        /* Database outage: no acknowledgement; next bounded tick retries. */
      }
  }

  public boolean processOne() {
    return Boolean.TRUE.equals(
        tx.execute(
            status -> {
              var rows =
                  db.queryForList(
                      "SELECT * FROM indexing.state WHERE status='pending' AND retry_at<=now() ORDER BY retry_at LIMIT 1 FOR UPDATE SKIP LOCKED");
              if (rows.isEmpty()) return false;
              var row = rows.getFirst();
              UUID tenant = (UUID) row.get("tenant_id"), id = (UUID) row.get("aggregate_id");
              String type = (String) row.get("aggregate_type");
              long desired = ((Number) row.get("desired_version")).longValue();
              try {
                Projection projection =
                    type.equals("customer") ? null : source.get(tenant, type, id);
                if (projection != null
                    && (!projection.tenantId().equals(tenant)
                        || !projection.id().equals(id)
                        || !projection.type().equals(type)
                        || projection.version() < desired))
                  throw new PermanentIndexException("Source projection not current");
                long applied = projection == null ? desired : projection.version();
                boolean deleted = projection == null || projection.deleted();
                String hash = null;
                if (!deleted) {
                  String content = projection.title() + "\n" + projection.text();
                  if (content.length() > 16000)
                    throw new PermanentIndexException("Projection exceeds embedding bound");
                  hash = Hashes.sha256(content);
                  vectors.upsert(projection, embeddings.embed(content));
                }
                // Versioned IDs make late remote writes harmless to newer points; source-side
                // validation
                // hides any stale remnants until reconciliation removes them. Never delete future
                // versions.
                vectors.deleteThrough(tenant, type, id, applied, deleted);
                db.update(
                    "UPDATE indexing.state SET applied_version=?,desired_version=greatest(desired_version,?),deleted=?,content_hash=?,attempts=0,status='applied',last_error=NULL,updated_at=now() WHERE tenant_id=? AND aggregate_type=? AND aggregate_id=?",
                    applied,
                    applied,
                    deleted,
                    hash,
                    tenant,
                    type,
                    id);
                db.update(
                    "UPDATE indexing.inbox SET status='done' WHERE tenant_id=? AND aggregate_type=? AND aggregate_id=? AND aggregate_version<=? AND status='pending'",
                    tenant,
                    type,
                    id,
                    applied);
              } catch (RuntimeException failed) {
                int attempts = Math.min(1000000, ((Number) row.get("attempts")).intValue() + 1);
                boolean permanent = failed instanceof PermanentIndexException;
                db.update(
                    "UPDATE indexing.state SET attempts=?,retry_at=now()+(? * interval '1 second'),status=?,last_error=?,updated_at=now() WHERE tenant_id=? AND aggregate_type=? AND aggregate_id=?",
                    attempts,
                    Math.min(60, 1 << Math.min(attempts, 5)),
                    permanent && attempts >= 5 ? "quarantined" : "pending",
                    permanent ? "invalid_projection" : "dependency_unavailable",
                    tenant,
                    type,
                    id);
              }
              return true;
            }));
  }
}
