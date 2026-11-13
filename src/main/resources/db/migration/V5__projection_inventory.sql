-- Materialized metadata only; one INSERT SELECT observes one MVCC snapshot.
CREATE TABLE commerce.projection_inventory_runs (
 id uuid PRIMARY KEY, created_at timestamptz NOT NULL DEFAULT now(),
 expires_at timestamptz NOT NULL DEFAULT now()+interval '24 hours',
 item_count integer NOT NULL DEFAULT 0 CHECK(item_count BETWEEN 0 AND 100000)
);
CREATE TABLE commerce.projection_inventory_items (
 run_id uuid NOT NULL REFERENCES commerce.projection_inventory_runs(id) ON DELETE CASCADE,
 position bigint NOT NULL, tenant_id uuid NOT NULL, aggregate_type text NOT NULL,
 aggregate_id uuid NOT NULL, aggregate_version bigint NOT NULL, deleted boolean NOT NULL,
 PRIMARY KEY(run_id,position)
);
