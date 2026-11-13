ALTER TABLE indexing.reconcile_runs ADD COLUMN force_embeddings boolean NOT NULL DEFAULT false;
ALTER TABLE indexing.repairs ADD COLUMN force_embeddings boolean NOT NULL DEFAULT false;
-- Canonical event identity is independent of an immutable transport/quarantine receipt.
CREATE TABLE indexing.event_admissions (
 event_id uuid PRIMARY KEY, event_hash varchar(64) NOT NULL,
 admitted_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO indexing.event_admissions(event_id,event_hash)
SELECT event_id,event_hash FROM indexing.inbox WHERE tenant_id IS NOT NULL;
CREATE TABLE indexing.recovery_jobs (
 id uuid PRIMARY KEY, request_hash varchar(64) NOT NULL,
 kind text NOT NULL CHECK(kind IN ('backfill','projection','notification')),
 tenant_id uuid, aggregate_type text, aggregate_id uuid, receipt_id uuid,
 target_version bigint, canonical_event_id uuid,
 status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','admitted','complete','failed')),
 outcome text NOT NULL DEFAULT 'queued', attempts integer NOT NULL DEFAULT 0,
 retry_at timestamptz NOT NULL DEFAULT now(), created_at timestamptz NOT NULL DEFAULT now(),
 updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX recovery_pending ON indexing.recovery_jobs(retry_at) WHERE status IN ('pending','admitted');
GRANT SELECT,INSERT ON indexing.event_admissions TO index_app;
GRANT SELECT,INSERT,UPDATE ON indexing.recovery_jobs TO index_app;
