#!/usr/bin/env sh
set -eu
export PGPASSWORD="$POSTGRES_PASSWORD"
psql -X --no-password --username legacy --dbname legacy --quiet <<'SQL'
\set ON_ERROR_STOP on
\getenv migration_password ANALYTICS_MIGRATION_PASSWORD
\getenv ingest_password ANALYTICS_INGEST_PASSWORD
\getenv publisher_password ANALYTICS_PUBLISHER_PASSWORD
\getenv reader_password ANALYTICS_READER_PASSWORD
SELECT format('CREATE ROLE %I',name) FROM unnest(ARRAY['analytics_migrator','analytics_ingest','analytics_publisher','analytics_reader']) name WHERE NOT EXISTS(SELECT FROM pg_roles WHERE rolname=name) \gexec
SELECT format('ALTER ROLE analytics_migrator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD %L',:'migration_password') \gexec
SELECT format('ALTER ROLE analytics_ingest LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD %L',:'ingest_password') \gexec
SELECT format('ALTER ROLE analytics_publisher LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD %L',:'publisher_password') \gexec
SELECT format('ALTER ROLE analytics_reader LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD %L',:'reader_password') \gexec
SELECT 'CREATE DATABASE legacy_analytics OWNER analytics_migrator' WHERE NOT EXISTS(SELECT FROM pg_database WHERE datname='legacy_analytics') \gexec
REVOKE ALL ON DATABASE legacy_analytics FROM PUBLIC;
GRANT CONNECT ON DATABASE legacy_analytics TO analytics_ingest,analytics_publisher,analytics_reader;
\connect legacy_analytics
REVOKE ALL ON SCHEMA public FROM PUBLIC;
SQL
