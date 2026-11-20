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

  @org.springframework.beans.factory.annotation.Autowired(required = false)
  private io.opentelemetry.api.OpenTelemetry telemetry;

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
    TraceContext.run(
        telemetry,
        event.traceparent(),
        "index.receive",
        () ->
            tx.executeWithoutResult(
                status -> {
                  var admission = EventAdmission.reserve(db, event, hash);
                  if (admission == EventAdmission.Result.COLLISION) {
                    quarantine(record, "event_id_collision");
                    return;
                  }
                  if (admission == EventAdmission.Result.SAME) return;
                  int inserted =
                      db.update(
                          "INSERT INTO indexing.inbox(event_id,event_hash,topic,partition_id,offset_id,tenant_id,aggregate_type,aggregate_id,aggregate_version,occurred_at,traceparent,status) VALUES(?,?,?,?,?,?,?,?,?,?,?,'pending') ON CONFLICT DO NOTHING",
                          event.eventId(),
                          hash,
                          record.topic(),
                          record.partition(),
                          record.offset(),
                          event.tenantId(),
                          event.type(),
                          event.id(),
                          event.version(),
                          Timestamp.from(event.occurredAt()),
                          event.traceparent());
                  if (inserted == 0) {
                    status.setRollbackOnly();
                    return;
                  } // A historical quarantined offset requires explicit replay.
                  EventAdmission.desire(db, event);
                  db.update(
                      "UPDATE indexing.inbox SET status='done',completed_at=clock_timestamp() WHERE event_id=? AND aggregate_version <= (SELECT applied_version FROM indexing.generation_state WHERE generation_id=(SELECT active_id FROM indexing.generation_control) AND tenant_id=? AND aggregate_type=? AND aggregate_id=?)",
                      event.eventId(),
                      event.tenantId(),
                      event.type(),
                      event.id());
                }));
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
