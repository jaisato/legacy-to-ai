CREATE TABLE analytics.batches (
 id uuid PRIMARY KEY,
 state text NOT NULL CHECK(state IN ('prepared','committing','published')),
 checksum char(64) NOT NULL,
 item_count integer NOT NULL CHECK(item_count BETWEEN 1 AND 1000),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 published_at timestamptz,
 table_uuid uuid,
 snapshot_id bigint,
 commit_request jsonb,
 CHECK((state='prepared' AND commit_request IS NULL AND table_uuid IS NULL AND snapshot_id IS NULL)
   OR (state IN ('committing','published') AND commit_request IS NOT NULL AND table_uuid IS NOT NULL AND snapshot_id IS NOT NULL)),
 CHECK((state='published')=(published_at IS NOT NULL))
);
CREATE UNIQUE INDEX single_unresolved_publication ON analytics.batches((true)) WHERE state<>'published';
CREATE TABLE analytics.batch_items (
 event_id uuid PRIMARY KEY REFERENCES analytics.events(event_id),
 batch_id uuid NOT NULL REFERENCES analytics.batches(id)
);
CREATE INDEX batch_items_batch ON analytics.batch_items(batch_id);
GRANT SELECT,INSERT ON analytics.batches,analytics.batch_items TO analytics_publisher;
GRANT UPDATE(state,published_at,table_uuid,snapshot_id,commit_request) ON analytics.batches TO analytics_publisher;
GRANT SELECT ON analytics.batches,analytics.batch_items TO analytics_reader;
