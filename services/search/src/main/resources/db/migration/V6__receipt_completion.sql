-- Bound each acknowledgement pass to a pending-receipt page, including ineligible receipts.
CREATE INDEX inbox_pending_ack_page ON indexing.inbox(event_id) WHERE status='pending';
CREATE TABLE indexing.receipt_ack_cursor (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 active_generation_id uuid NOT NULL REFERENCES indexing.generations(id),
 last_event_id uuid
);
INSERT INTO indexing.receipt_ack_cursor(active_generation_id)
SELECT active_id FROM indexing.generation_control;
GRANT SELECT,UPDATE ON indexing.receipt_ack_cursor TO index_app;
