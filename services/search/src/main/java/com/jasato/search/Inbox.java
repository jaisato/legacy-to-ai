package com.jasato.search;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
public class Inbox {
  private final JdbcTemplate db;
  private final TransactionTemplate tx;
  private final ObjectMapper json;

  public Inbox(JdbcTemplate db, TransactionTemplate tx, ObjectMapper json) {
    this.db = db;
    this.tx = tx;
    this.json = json;
  }

  public void receive(ConsumerRecord<String, String> record) {
    Notification event;
    try {
      event = Notification.parse(json, record.value(), record.key(), record.topic());
    } catch (Exception invalid) {
      quarantine(record, "invalid_contract");
      return;
    }
    String hash = Hashes.sha256(record.value());
    tx.executeWithoutResult(
        status -> {
          var existing =
              db.queryForList(
                  "SELECT event_hash FROM indexing.inbox WHERE event_id=?",
                  String.class,
                  event.eventId());
          if (!existing.isEmpty()) {
            if (!existing.getFirst().equals(hash)) quarantine(record, "event_id_collision");
            return;
          }
          int inserted =
              db.update(
                  "INSERT INTO indexing.inbox(event_id,event_hash,topic,partition_id,offset_id,tenant_id,aggregate_type,aggregate_id,aggregate_version,occurred_at,status) VALUES(?,?,?,?,?,?,?,?,?,?,'pending') ON CONFLICT DO NOTHING",
                  event.eventId(),
                  hash,
                  record.topic(),
                  record.partition(),
                  record.offset(),
                  event.tenantId(),
                  event.type(),
                  event.id(),
                  event.version(),
                  Timestamp.from(event.occurredAt()));
          if (inserted == 0) return;
          db.update(
              "INSERT INTO indexing.state(tenant_id,aggregate_type,aggregate_id,desired_version) VALUES(?,?,?,?) ON CONFLICT(tenant_id,aggregate_type,aggregate_id) DO UPDATE SET desired_version=greatest(indexing.state.desired_version,excluded.desired_version), status=CASE WHEN excluded.desired_version>indexing.state.applied_version THEN 'pending' ELSE indexing.state.status END, attempts=CASE WHEN excluded.desired_version>indexing.state.desired_version THEN 0 ELSE indexing.state.attempts END,retry_at=CASE WHEN excluded.desired_version>indexing.state.desired_version THEN now() ELSE indexing.state.retry_at END",
              event.tenantId(),
              event.type(),
              event.id(),
              event.version());
          db.update(
              "UPDATE indexing.inbox SET status='done' WHERE event_id=? AND aggregate_version <= (SELECT applied_version FROM indexing.state WHERE tenant_id=? AND aggregate_type=? AND aggregate_id=?)",
              event.eventId(),
              event.tenantId(),
              event.type(),
              event.id());
        });
  }

  private void quarantine(ConsumerRecord<String, String> record, String reason) {
    UUID id =
        UUID.nameUUIDFromBytes(
            ("invalid:" + record.topic() + ":" + record.partition() + ":" + record.offset())
                .getBytes(StandardCharsets.UTF_8));
    db.update(
        "INSERT INTO indexing.inbox(event_id,event_hash,topic,partition_id,offset_id,status,reason) VALUES(?,?,?,?,?,'quarantined',?) ON CONFLICT DO NOTHING",
        id,
        Hashes.sha256(String.valueOf(record.value())),
        record.topic(),
        record.partition(),
        record.offset(),
        reason);
  }
}
