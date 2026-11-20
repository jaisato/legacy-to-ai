package com.jasato.search;

import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** Completes receipts after cutover without an aggregate-wide update inside the cutover fence. */
@Component
@Profile("!migrate")
public class ReceiptAcknowledgements {
  private final JdbcTemplate db;
  private final NamedParameterJdbcTemplate named;
  private final TransactionTemplate tx;
  private final boolean enabled;

  public ReceiptAcknowledgements(
      JdbcTemplate db,
      TransactionTemplate transactions,
      @Value("${index.enabled:true}") boolean enabled) {
    this.db = db;
    this.named = new NamedParameterJdbcTemplate(db);
    this.enabled = enabled;
    this.tx = new TransactionTemplate(transactions.getTransactionManager());
    this.tx.setTimeout(5);
  }

  @Scheduled(fixedDelay = 250)
  public void scheduled() {
    if (!enabled) return;
    try {
      sweep();
    } catch (RuntimeException deferred) {
      /* Gate/DB outage preserves receipts and cursor. */
    }
  }

  public record Batch(int inspected, int acknowledged) {}

  public Batch sweep() {
    return tx.execute(
        status -> {
          MaintenanceFence.shared(db);
          UUID active =
              db.queryForObject("SELECT active_id FROM indexing.generation_control", UUID.class);
          var cursors =
              db.queryForList(
                  "SELECT * FROM indexing.receipt_ack_cursor WHERE singleton FOR UPDATE SKIP LOCKED");
          if (cursors.isEmpty()) return new Batch(0, 0);
          var row = cursors.getFirst();
          UUID cursor =
              active.equals(row.get("active_generation_id"))
                  ? (UUID) row.get("last_event_id")
                  : null;
          // First bound the examined page, THEN evaluate eligibility. Ineligible oldest receipts
          // cannot monopolize every tick. New random IDs behind the cursor are visited after wrap.
          List<UUID> page =
              cursor == null
                  ? db.queryForList(
                      "SELECT event_id FROM indexing.inbox WHERE status='pending' ORDER BY event_id LIMIT 100",
                      UUID.class)
                  : db.queryForList(
                      "SELECT event_id FROM indexing.inbox WHERE status='pending' AND event_id>? ORDER BY event_id LIMIT 100",
                      UUID.class,
                      cursor);
          int acknowledged = 0;
          if (!page.isEmpty()) {
            var locked =
                named.queryForList(
                    "SELECT event_id FROM indexing.inbox WHERE event_id IN (:ids) AND status='pending' FOR UPDATE SKIP LOCKED",
                    Map.of("ids", page),
                    UUID.class);
            if (!locked.isEmpty())
              acknowledged =
                  named.update(
                      "UPDATE indexing.inbox i SET status='done',completed_at=clock_timestamp() FROM indexing.generation_state s WHERE i.event_id IN (:ids) AND i.status='pending' AND s.generation_id=:active AND s.tenant_id=i.tenant_id AND s.aggregate_type=i.aggregate_type AND s.aggregate_id=i.aggregate_id AND s.applied_version>=i.aggregate_version",
                      Map.of("ids", locked, "active", active));
          }
          // Applied version proves older receipts even when a newer desired version is quarantined.
          db.update(
              "UPDATE indexing.receipt_ack_cursor SET active_generation_id=?,last_event_id=? WHERE singleton",
              active,
              page.isEmpty() ? null : page.getLast());
          return new Batch(page.size(), acknowledged);
        });
  }
}
