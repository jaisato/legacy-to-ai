CREATE SCHEMA IF NOT EXISTS indexing;
CREATE TABLE indexing.inbox (
 event_id uuid PRIMARY KEY,
 event_hash varchar(64) NOT NULL,
 topic text NOT NULL, partition_id integer NOT NULL, offset_id bigint NOT NULL,
 tenant_id uuid, aggregate_type text, aggregate_id uuid, aggregate_version bigint,
 occurred_at timestamptz,
 status text NOT NULL CHECK(status IN ('pending','done','quarantined')),
 reason text,
 received_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(topic,partition_id,offset_id)
);
CREATE TABLE indexing.state (
 tenant_id uuid NOT NULL, aggregate_type text NOT NULL, aggregate_id uuid NOT NULL,
 desired_version bigint NOT NULL, applied_version bigint NOT NULL DEFAULT 0,
 deleted boolean NOT NULL DEFAULT false, content_hash varchar(64),
 attempts integer NOT NULL DEFAULT 0, retry_at timestamptz NOT NULL DEFAULT now(),
 status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','applied','quarantined')),
 last_error text, updated_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(tenant_id,aggregate_type,aggregate_id)
);
CREATE INDEX state_pending ON indexing.state(retry_at) WHERE status='pending';
GRANT USAGE ON SCHEMA indexing TO index_app;
GRANT SELECT,INSERT,UPDATE ON ALL TABLES IN SCHEMA indexing TO index_app;
