package com.jasato.search;

import org.springframework.jdbc.core.JdbcTemplate;

/** Always acquire before aggregate/queue locks. PostgreSQL transaction-scoped, across JVMs. */
final class MaintenanceFence {
  private MaintenanceFence() {}

  static void shared(JdbcTemplate db) {
    db.execute("SELECT pg_advisory_xact_lock_shared(7410292)");
    open(db);
  }

  static void recovery(JdbcTemplate db, java.util.UUID generation) {
    db.execute("SELECT pg_advisory_xact_lock_shared(7410292)");
    if (Boolean.TRUE.equals(
            db.queryForObject("SELECT gated FROM indexing.generation_control", Boolean.class))
        && !recovering(db, generation))
      throw new IllegalStateException("Generation transition pending");
  }

  static boolean recovering(JdbcTemplate db, java.util.UUID generation) {
    return Boolean.TRUE.equals(
        db.queryForObject(
            "SELECT EXISTS(SELECT 1 FROM indexing.generation_operations WHERE target_id=? AND kind='recover' AND phase IN ('pending','validating'))",
            Boolean.class,
            generation));
  }

  static void open(JdbcTemplate db) {
    if (Boolean.TRUE.equals(
        db.queryForObject("SELECT gated FROM indexing.generation_control", Boolean.class)))
      throw new IllegalStateException("Generation transition pending");
  }

  static void exclusive(JdbcTemplate db) {
    db.execute("SELECT pg_advisory_xact_lock(7410292)");
  }
}
