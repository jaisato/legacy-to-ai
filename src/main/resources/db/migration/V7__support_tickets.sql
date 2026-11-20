-- Opened by an internal service after a human approval; only the approval's SHA-256 is kept.
CREATE TABLE commerce.support_tickets (
 id uuid PRIMARY KEY, tenant_id uuid NOT NULL REFERENCES commerce.tenants(id),
 external_ref text NOT NULL CHECK(external_ref ~ '^[0-9a-f]{64}$'),
 category text NOT NULL CHECK(category IN ('infrastructure','rolling_stock','weather','third_party','staff','other')),
 priority text NOT NULL CHECK(priority IN ('P1','P2','P3','P4')),
 title text NOT NULL CHECK(char_length(title) BETWEEN 1 AND 120),
 description text NOT NULL CHECK(char_length(description) BETWEEN 1 AND 2000),
 affected_lines text[] NOT NULL CHECK(array_position(affected_lines,NULL) IS NULL
   AND array_to_string(affected_lines,',') ~ '^[A-Za-z0-9_-]{1,16}(,[A-Za-z0-9_-]{1,16}){0,19}$'),
 status text NOT NULL CHECK(status IN ('OPEN','ACKNOWLEDGED','CLOSED')),
 opened_by text NOT NULL CHECK(char_length(opened_by) BETWEEN 1 AND 64),
 approved_by text NOT NULL CHECK(char_length(approved_by) BETWEEN 1 AND 128),
 approval_ref text NOT NULL CHECK(approval_ref ~ '^[0-9a-f]{64}$'),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 version bigint NOT NULL CHECK(version>0),
 UNIQUE(tenant_id,external_ref)
);
