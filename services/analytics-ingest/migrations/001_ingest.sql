CREATE TABLE analytics.events (
 event_id uuid PRIMARY KEY, event_hash char(64) NOT NULL,
 tenant_id uuid NOT NULL, aggregate_type text NOT NULL CHECK(aggregate_type IN ('customer','product','order')),
 aggregate_id uuid NOT NULL, aggregate_version bigint NOT NULL CHECK(aggregate_version>0),
 event_type text NOT NULL, schema_version smallint NOT NULL CHECK(schema_version IN (1,2)),
 occurred_at timestamptz NOT NULL, received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 baseline_id uuid, snapshot_available boolean NOT NULL,
 facts_hash char(64), deleted boolean, currency text, amount numeric(16,2), stock bigint,
 status text, line_count bigint, total_quantity bigint,
 CHECK(snapshot_available=(schema_version=2)),
 CHECK(baseline_id IS NULL OR schema_version=2),
 CHECK(aggregate_type<>'order' OR event_type<>'order.deleted'),
 CHECK((baseline_id IS NOT NULL)=(event_type=aggregate_type||'.snapshot')),
 CHECK(event_type IN (aggregate_type||'.created',aggregate_type||'.updated',aggregate_type||'.deleted',aggregate_type||'.snapshot',aggregate_type||'.legacy')),
 CHECK((NOT snapshot_available AND facts_hash IS NULL AND deleted IS NULL AND currency IS NULL AND amount IS NULL AND stock IS NULL AND status IS NULL AND line_count IS NULL AND total_quantity IS NULL)
  OR (snapshot_available AND facts_hash IS NOT NULL AND deleted IS NOT NULL AND
   ((aggregate_type='customer' AND currency IS NULL AND amount IS NULL AND stock IS NULL AND status IS NULL AND line_count IS NULL AND total_quantity IS NULL)
    OR (aggregate_type='product' AND currency IS NOT NULL AND amount IS NOT NULL AND stock IS NOT NULL AND currency='EUR' AND amount BETWEEN 0 AND 999999999999.99 AND stock BETWEEN 0 AND 1000000 AND status IS NULL AND line_count IS NULL AND total_quantity IS NULL)
    OR (aggregate_type='order' AND NOT deleted AND currency IS NOT NULL AND amount IS NOT NULL AND status IS NOT NULL AND line_count IS NOT NULL AND total_quantity IS NOT NULL AND currency='EUR' AND amount BETWEEN 0 AND 99999999999999.99 AND stock IS NULL AND status IN ('CREATED','CONFIRMED','SHIPPED','DELIVERED','CANCELLED') AND line_count BETWEEN 1 AND 100 AND total_quantity BETWEEN 1 AND 1000000))))
);
CREATE INDEX events_aggregate_versions ON analytics.events(tenant_id,aggregate_type,aggregate_id,aggregate_version DESC);
CREATE INDEX events_baseline ON analytics.events(baseline_id) WHERE baseline_id IS NOT NULL;
CREATE TABLE analytics.versions (
 tenant_id uuid NOT NULL, aggregate_type text NOT NULL, aggregate_id uuid NOT NULL,
 aggregate_version bigint NOT NULL, facts_hash char(64) NOT NULL,
 PRIMARY KEY(tenant_id,aggregate_type,aggregate_id,aggregate_version)
);
CREATE TABLE analytics.receipts (
 topic text NOT NULL, partition_id integer NOT NULL CHECK(partition_id>=0), offset_id bigint NOT NULL CHECK(offset_id>=0),
 record_hash char(64) NOT NULL, event_id uuid REFERENCES analytics.events(event_id),
 disposition text NOT NULL CHECK(disposition IN ('accepted','duplicate','quarantined')),
 reason text CHECK(reason IN ('invalid_contract','event_id_collision','version_collision')),
 staged_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(topic,partition_id,offset_id),
 CHECK((disposition='quarantined')=(reason IS NOT NULL))
);
CREATE TABLE analytics.capacity (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 events bigint NOT NULL DEFAULT 0 CHECK(events>=0), receipts bigint NOT NULL DEFAULT 0 CHECK(receipts>=0),
 max_events bigint NOT NULL DEFAULT 2000000 CHECK(max_events>0),
 max_receipts bigint NOT NULL DEFAULT 5000000 CHECK(max_receipts>0)
);
INSERT INTO analytics.capacity(singleton) VALUES(true);
GRANT USAGE ON SCHEMA analytics TO analytics_ingest,analytics_publisher,analytics_reader;
GRANT SELECT,INSERT ON analytics.events,analytics.versions,analytics.receipts TO analytics_ingest;
GRANT SELECT,UPDATE(events,receipts) ON analytics.capacity TO analytics_ingest;
GRANT SELECT ON analytics.events,analytics.receipts,analytics.capacity TO analytics_publisher,analytics_reader;
CREATE TABLE analytics.origin(singleton boolean PRIMARY KEY CHECK(singleton),cluster_id text NOT NULL);
GRANT SELECT,INSERT ON analytics.origin TO analytics_ingest;
