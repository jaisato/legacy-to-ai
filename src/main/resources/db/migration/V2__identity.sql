CREATE TABLE commerce.tenants (
    id uuid PRIMARY KEY,
    name varchar(120) NOT NULL
);
CREATE TABLE commerce.users (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES commerce.tenants(id),
    username varchar(160) NOT NULL UNIQUE,
    password_hash varchar(100) NOT NULL,
    role varchar(16) NOT NULL CHECK (role IN ('ADMIN', 'OPERATOR', 'CUSTOMER')),
    customer_id uuid,
    is_active boolean NOT NULL DEFAULT true,
    UNIQUE (tenant_id, id)
);
CREATE TABLE commerce.api_tokens (
    token_hash char(64) PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES commerce.users(id),
    expires_at timestamptz NOT NULL,
    revoked boolean NOT NULL DEFAULT false
);
CREATE INDEX api_tokens_user_id ON commerce.api_tokens(user_id);
-- Provisioning creates the role in Compose; portable tests may use their own runtime role.
DO $$ BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname='legacy_app') THEN
        GRANT USAGE ON SCHEMA commerce TO legacy_app;
        GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA commerce TO legacy_app;
        ALTER DEFAULT PRIVILEGES IN SCHEMA commerce GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO legacy_app;
        ALTER DEFAULT PRIVILEGES IN SCHEMA commerce GRANT USAGE, SELECT ON SEQUENCES TO legacy_app;
    END IF;
END $$;
