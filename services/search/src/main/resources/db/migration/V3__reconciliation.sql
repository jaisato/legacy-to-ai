CREATE TABLE indexing.reconcile_runs (
 id uuid PRIMARY KEY, phase text NOT NULL DEFAULT 'inventory' CHECK(phase IN ('inventory','physical','draining','complete','expired','capacity_exceeded')),
 inventory_cursor bigint NOT NULL DEFAULT 0, point_cursor text,
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
 last_error text, attempts integer NOT NULL DEFAULT 0, retry_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX one_active_reconcile ON indexing.reconcile_runs((true)) WHERE phase IN ('inventory','physical','draining');
CREATE TABLE indexing.repairs (
 id uuid PRIMARY KEY, run_id uuid NOT NULL REFERENCES indexing.reconcile_runs(id),
 tenant_id uuid, aggregate_type text, aggregate_id uuid, source_version bigint,
 point_id text, outcome text, status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','done','failed')),
 attempts integer NOT NULL DEFAULT 0, retry_at timestamptz NOT NULL DEFAULT now(), last_error text,
 CHECK ((point_id IS NOT NULL) <> (tenant_id IS NOT NULL))
);
CREATE INDEX repair_pending ON indexing.repairs(retry_at) WHERE status='pending';
GRANT SELECT, INSERT, UPDATE ON indexing.reconcile_runs,indexing.repairs TO index_app;
