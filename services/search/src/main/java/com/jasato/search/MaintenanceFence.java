package com.jasato.search;

import org.springframework.jdbc.core.JdbcTemplate;

/** Always acquire before aggregate/queue locks. PostgreSQL transaction-scoped, across JVMs. */
final class MaintenanceFence {
  private MaintenanceFence() {}

  static void shared(JdbcTemplate db) {
    db.execute("SELECT pg_advisory_xact_lock_shared(7410292)");
  }

  static void exclusive(JdbcTemplate db) {
    db.execute("SELECT pg_advisory_xact_lock(7410292)");
  }
}
