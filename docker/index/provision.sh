#!/usr/bin/env sh
set -eu
export PGPASSWORD="$POSTGRES_PASSWORD"
psql --no-password --username legacy --dbname legacy --quiet <<'SQL'
\set ON_ERROR_STOP on
\getenv migrator_password INDEX_MIGRATION_PASSWORD
\getenv app_password INDEX_DATABASE_PASSWORD
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='index_migrator') THEN CREATE ROLE index_migrator; END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='index_app') THEN CREATE ROLE index_app; END IF;
END $$;
SELECT format('ALTER ROLE index_migrator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD %L', :'migrator_password') \gexec
SELECT format('ALTER ROLE index_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD %L', :'app_password') \gexec
SELECT 'CREATE DATABASE legacy_index OWNER index_migrator' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname='legacy_index') \gexec
REVOKE ALL ON DATABASE legacy_index FROM PUBLIC;
GRANT CONNECT ON DATABASE legacy_index TO index_migrator, index_app;
\connect legacy_index
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA IF NOT EXISTS indexing AUTHORIZATION index_migrator;
GRANT USAGE ON SCHEMA indexing TO index_app;
REVOKE DELETE ON ALL TABLES IN SCHEMA indexing FROM index_app;
ALTER DEFAULT PRIVILEGES FOR ROLE index_migrator IN SCHEMA indexing REVOKE ALL ON TABLES FROM index_app;
SELECT format('GRANT SELECT, INSERT, UPDATE ON TABLE %s TO index_app', name)
  FROM (VALUES ('indexing.inbox'), ('indexing.state'), ('indexing.reconcile_runs'), ('indexing.repairs'), ('indexing.recovery_jobs')) AS required(name)
  WHERE to_regclass(name) IS NOT NULL \gexec
SELECT 'REVOKE UPDATE ON indexing.event_admissions FROM index_app' WHERE to_regclass('indexing.event_admissions') IS NOT NULL \gexec
SELECT 'GRANT SELECT, INSERT ON indexing.event_admissions TO index_app' WHERE to_regclass('indexing.event_admissions') IS NOT NULL \gexec
SQL
