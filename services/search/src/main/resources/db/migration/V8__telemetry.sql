ALTER TABLE indexing.inbox ADD COLUMN traceparent varchar(55), ADD COLUMN completed_at timestamptz;
CREATE INDEX inbox_trace_pending ON indexing.inbox(tenant_id,aggregate_type,aggregate_id,aggregate_version DESC)
  WHERE status='pending' AND traceparent IS NOT NULL;
CREATE INDEX inbox_completed_recent ON indexing.inbox(completed_at) WHERE completed_at IS NOT NULL;
