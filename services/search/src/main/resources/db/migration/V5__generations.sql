-- Runtime descriptors are immutable; state/control columns alone are mutable.
CREATE TABLE indexing.generations (
 id uuid PRIMARY KEY, collection text UNIQUE NOT NULL,
 model_revision text NOT NULL, dimensions integer NOT NULL, distance text NOT NULL,
 template_revision text NOT NULL, query_revision text NOT NULL,
 legacy_ids boolean NOT NULL DEFAULT false,
 lifecycle text NOT NULL CHECK(lifecycle IN ('building','validating','active','retired','aborted','pruning','pruned')),
 collection_ready boolean NOT NULL DEFAULT false, recovery_required boolean NOT NULL DEFAULT false,
 validation_run uuid, created_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO indexing.generations VALUES ('00000000-0000-0000-0000-000000000001','legacy_bge_m3_790764_v1','bge-m3:7907646426070047a77226ac3e684fbbe8410524f7b4a74d02837e43f2146bab',1024,'Cosine','v1','raw-v1',true,'active',false,false,NULL,now());
CREATE TABLE indexing.generation_control (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 active_id uuid NOT NULL REFERENCES indexing.generations(id),
 gated boolean NOT NULL DEFAULT false, intent_id uuid, revision bigint NOT NULL DEFAULT 0
);
INSERT INTO indexing.generation_control(active_id) VALUES ('00000000-0000-0000-0000-000000000001');
CREATE TABLE indexing.generation_intents (
 id uuid PRIMARY KEY, kind text NOT NULL CHECK(kind IN ('activate','rollback','bootstrap','repair','prune','abort','rebuild')),
 from_id uuid NOT NULL REFERENCES indexing.generations(id), target_id uuid NOT NULL REFERENCES indexing.generations(id),
 revision bigint NOT NULL, status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','complete')),
 attempts integer NOT NULL DEFAULT 0, last_error text, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE indexing.generation_state (
 generation_id uuid NOT NULL REFERENCES indexing.generations(id),
 tenant_id uuid NOT NULL, aggregate_type text NOT NULL, aggregate_id uuid NOT NULL,
 desired_version bigint NOT NULL, applied_version bigint NOT NULL DEFAULT 0,
 deleted boolean NOT NULL DEFAULT false, content_hash varchar(64),
 attempts integer NOT NULL DEFAULT 0, retry_at timestamptz NOT NULL DEFAULT now(),
 status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','applied','quarantined')),
 last_error text, updated_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(generation_id,tenant_id,aggregate_type,aggregate_id),
 FOREIGN KEY(tenant_id,aggregate_type,aggregate_id) REFERENCES indexing.state
);
INSERT INTO indexing.generation_state(generation_id,tenant_id,aggregate_type,aggregate_id,desired_version,applied_version,deleted,content_hash,attempts,retry_at,status,last_error,updated_at)
SELECT '00000000-0000-0000-0000-000000000001',tenant_id,aggregate_type,aggregate_id,desired_version,applied_version,deleted,content_hash,attempts,retry_at,status,last_error,updated_at FROM indexing.state;
CREATE INDEX generation_unapplied ON indexing.generation_state(generation_id) WHERE status<>'applied';
CREATE INDEX generation_pending ON indexing.generation_state(retry_at,updated_at) WHERE status='pending';
ALTER TABLE indexing.reconcile_runs ADD COLUMN generation_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000001' REFERENCES indexing.generations(id);
ALTER TABLE indexing.repairs ADD COLUMN generation_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000001' REFERENCES indexing.generations(id);
DROP INDEX indexing.one_active_reconcile;
CREATE UNIQUE INDEX one_active_reconcile ON indexing.reconcile_runs(generation_id) WHERE phase IN ('inventory','physical','draining');
GRANT SELECT,INSERT ON indexing.generations,indexing.generation_intents TO index_app;
GRANT UPDATE(lifecycle,collection_ready,validation_run,recovery_required) ON indexing.generations TO index_app;
GRANT UPDATE(status,attempts,last_error) ON indexing.generation_intents TO index_app;
GRANT SELECT,UPDATE ON indexing.generation_control TO index_app;
GRANT SELECT,INSERT,UPDATE ON indexing.generation_state TO index_app;
CREATE TABLE indexing.generation_operations (
 id uuid PRIMARY KEY, kind text NOT NULL CHECK(kind IN ('rebuild','activate','rollback','abort','prune','recover')),
 target_id uuid NOT NULL REFERENCES indexing.generations(id), template_revision text,
 phase text NOT NULL DEFAULT 'pending' CHECK(phase IN ('pending','validating','switch_pending','complete','failed')),
 run_id uuid, attempts integer NOT NULL DEFAULT 0, last_error text,
 retry_at timestamptz NOT NULL DEFAULT now(), created_at timestamptz NOT NULL DEFAULT now()
);
GRANT SELECT,INSERT ON indexing.generation_operations TO index_app;
GRANT UPDATE(phase,run_id,attempts,last_error,retry_at) ON indexing.generation_operations TO index_app;

ALTER TABLE indexing.reconcile_runs ADD COLUMN generation_recovery boolean NOT NULL DEFAULT false;
CREATE INDEX reconcile_fair ON indexing.reconcile_runs(updated_at) WHERE phase IN ('inventory','physical','draining');
CREATE INDEX generation_recovery_pending ON indexing.generation_operations(target_id) WHERE kind='recover' AND phase IN ('pending','validating');

CREATE INDEX repairs_run_status ON indexing.repairs(run_id,status);
