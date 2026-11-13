package com.jasato.legacy.projection;

import com.jasato.legacy.domain.DomainException;
import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class InventoryService {
  private final JdbcTemplate db;

  public InventoryService(JdbcTemplate db) {
    this.db = db;
  }

  @Transactional
  public Map<String, Object> create(UUID id) {
    // Bound concurrent materializations and storage, including idempotent retries.
    db.execute("SELECT pg_advisory_xact_lock(7410291)");
    var existing =
        db.queryForList("SELECT * FROM commerce.projection_inventory_runs WHERE id=?", id);
    if (!existing.isEmpty()) return describe(id);
    db.update(
        "DELETE FROM commerce.projection_inventory_items WHERE run_id IN (SELECT id FROM commerce.projection_inventory_runs WHERE expires_at<=now())");
    if (db.queryForObject(
            "SELECT count(*) FROM commerce.projection_inventory_runs WHERE expires_at>now()",
            Integer.class)
        >= 16) throw new DomainException(429, "Too many inventory snapshots");
    if (db.queryForObject("SELECT count(*) FROM commerce.projection_inventory_runs", Integer.class)
        >= 10000) throw new DomainException(429, "Inventory audit capacity reached");
    db.update("INSERT INTO commerce.projection_inventory_runs(id) VALUES(?)", id);
    int count =
        db.update(
            """
      INSERT INTO commerce.projection_inventory_items
      SELECT ?, row_number() OVER(ORDER BY tenant_id,aggregate_type,id),tenant_id,aggregate_type,id,version,deleted
      FROM (SELECT tenant_id,'customer' AS aggregate_type,id,version,true AS deleted FROM commerce.customers
        UNION ALL SELECT tenant_id,'product',id,version,deleted FROM commerce.products
        UNION ALL SELECT tenant_id,'order',id,version,false FROM commerce.orders) inventory
      ORDER BY tenant_id,aggregate_type,id LIMIT 100001
      """,
            id);
    if (count > 100000) throw new DomainException(413, "Inventory exceeds 100000 aggregate bound");
    db.update("UPDATE commerce.projection_inventory_runs SET item_count=? WHERE id=?", count, id);
    return describe(id);
  }

  public Map<String, Object> describe(UUID id) {
    var rows =
        db.queryForList(
            "SELECT id,item_count,expires_at,expires_at<=now() AS expired FROM commerce.projection_inventory_runs WHERE id=?",
            id);
    if (rows.isEmpty()) throw new DomainException(404, "Inventory not found");
    if (Boolean.TRUE.equals(rows.getFirst().get("expired")))
      throw new DomainException(410, "Inventory expired; start a new run");
    return rows.getFirst();
  }

  @Transactional(
      readOnly = true,
      isolation = org.springframework.transaction.annotation.Isolation.REPEATABLE_READ)
  public Map<String, Object> page(UUID id, long after, int limit) {
    if (after < 0 || limit < 1 || limit > 200)
      throw new DomainException(400, "Invalid inventory page");
    var run = describe(id);
    if (after > ((Number) run.get("item_count")).longValue())
      throw new DomainException(400, "Cursor exceeds inventory");
    var items =
        db.queryForList(
            "SELECT position,tenant_id,aggregate_type,aggregate_id,aggregate_version,deleted FROM commerce.projection_inventory_items WHERE run_id=? AND position>? ORDER BY position LIMIT ?",
            id,
            after,
            limit);
    return Map.of("run_id", id, "item_count", run.get("item_count"), "items", items);
  }
}
