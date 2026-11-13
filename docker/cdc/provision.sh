#!/usr/bin/env sh
set -eu
export PGPASSWORD="$POSTGRES_PASSWORD"
# Publication is pre-created by provisioning, never by the replication account.
# https://debezium.io/documentation/reference/3.3/connectors/postgresql.html
psql --no-password --username legacy --dbname legacy --quiet <<'SQL'
\set ON_ERROR_STOP on
\getenv cdc_password CDC_PASSWORD
DO $$ BEGIN
 IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='legacy_cdc') THEN CREATE ROLE legacy_cdc; END IF;
END $$;
SELECT format('ALTER ROLE legacy_cdc LOGIN REPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD %L', :'cdc_password') \gexec
GRANT CONNECT ON DATABASE legacy TO legacy_cdc;
GRANT USAGE ON SCHEMA commerce TO legacy_cdc;
REVOKE ALL ON ALL TABLES IN SCHEMA commerce FROM legacy_cdc;
GRANT SELECT ON commerce.outbox TO legacy_cdc;
DO $$ BEGIN
 IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname='legacy_outbox_publication') THEN
  CREATE PUBLICATION legacy_outbox_publication FOR TABLE commerce.outbox WITH (publish='insert');
 ELSE
  ALTER PUBLICATION legacy_outbox_publication SET TABLE commerce.outbox;
  ALTER PUBLICATION legacy_outbox_publication SET (publish='insert');
 END IF;
END $$;
SQL
