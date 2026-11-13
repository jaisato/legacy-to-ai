CREATE TABLE commerce.customers (
 id uuid PRIMARY KEY, tenant_id uuid NOT NULL REFERENCES commerce.tenants(id),
 name text NOT NULL, email text NOT NULL, version bigint NOT NULL CHECK(version>0),
 deleted boolean NOT NULL DEFAULT false, UNIQUE(tenant_id,id)
);
CREATE TABLE commerce.products (
 id uuid PRIMARY KEY, tenant_id uuid NOT NULL REFERENCES commerce.tenants(id),
 sku text NOT NULL, name text NOT NULL, description text NOT NULL,
 price numeric(14,2) NOT NULL CHECK(price>=0), stock integer NOT NULL CHECK(stock>=0),
 version bigint NOT NULL CHECK(version>0), deleted boolean NOT NULL DEFAULT false,
 UNIQUE(tenant_id,sku), UNIQUE(tenant_id,id)
);
CREATE TABLE commerce.outbox (
 id uuid PRIMARY KEY, aggregatetype text NOT NULL, aggregateid text NOT NULL,
 type text NOT NULL, payload jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE commerce.idempotency (
 tenant_id uuid NOT NULL, user_id uuid NOT NULL, route text NOT NULL, key text NOT NULL,
 request_hash text NOT NULL, response jsonb, created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(tenant_id,user_id,route,key)
);
CREATE INDEX outbox_created ON commerce.outbox(created_at);
CREATE INDEX customer_tenant ON commerce.customers(tenant_id);
CREATE INDEX product_tenant ON commerce.products(tenant_id);

CREATE UNIQUE INDEX outbox_aggregate_version ON commerce.outbox(aggregateid, ((payload->>'aggregate_version')::bigint));

-- Application events are append-only. Retention is a separate privileged operation.
DO $$ BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname='legacy_app') THEN
        REVOKE UPDATE, DELETE ON commerce.outbox FROM legacy_app;
    END IF;
END $$;
