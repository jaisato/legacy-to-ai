package com.jasato.search;

import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Methods participate in the caller's transaction; canonical insertion arbitrates concurrent IDs.
 */
final class EventAdmission {
  private EventAdmission() {}

  enum Result {
    NEW,
    SAME,
    COLLISION
  }

  static Result reserve(JdbcTemplate db, Notification event, String hash) {
    MaintenanceFence.shared(db);
    int inserted =
        db.update(
            "INSERT INTO indexing.event_admissions(event_id,event_hash) VALUES(?,?) ON CONFLICT DO NOTHING",
            event.eventId(),
            hash);
    String existing =
        db.queryForObject(
            "SELECT event_hash FROM indexing.event_admissions WHERE event_id=?",
            String.class,
            event.eventId());
    if (!hash.equals(existing)) return Result.COLLISION;
    return inserted == 1 ? Result.NEW : Result.SAME;
  }

  static void desire(JdbcTemplate db, Notification event) {
    db.update(
        "INSERT INTO indexing.state(tenant_id,aggregate_type,aggregate_id,desired_version) VALUES(?,?,?,?) ON CONFLICT(tenant_id,aggregate_type,aggregate_id) DO UPDATE SET desired_version=greatest(indexing.state.desired_version,excluded.desired_version), status=CASE WHEN excluded.desired_version>indexing.state.applied_version THEN 'pending' ELSE indexing.state.status END, attempts=CASE WHEN excluded.desired_version>indexing.state.desired_version THEN 0 ELSE indexing.state.attempts END,retry_at=CASE WHEN excluded.desired_version>indexing.state.desired_version THEN now() ELSE indexing.state.retry_at END",
        event.tenantId(),
        event.type(),
        event.id(),
        event.version());
    Generation.desire(db, event.tenantId(), event.type(), event.id(), event.version());
  }
}
