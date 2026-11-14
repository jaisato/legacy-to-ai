#!/usr/bin/env sh
set -eu
export PGPASSWORD="$POSTGRES_PASSWORD"
psql --no-password --username legacy --dbname legacy --quiet <<'SQL'
\set ON_ERROR_STOP on
\getenv migrator_password MIGRATION_PASSWORD
\getenv app_password APP_DATABASE_PASSWORD
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='legacy_migrator') THEN
        CREATE ROLE legacy_migrator;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='legacy_app') THEN
        CREATE ROLE legacy_app;
    END IF;
END $$;
SELECT format('ALTER ROLE legacy_migrator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD %L', :'migrator_password') \gexec
SELECT format('ALTER ROLE legacy_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD %L', :'app_password') \gexec
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT CONNECT, CREATE ON DATABASE legacy TO legacy_migrator;
GRANT CONNECT ON DATABASE legacy TO legacy_app;
GRANT USAGE, CREATE ON SCHEMA public TO legacy_migrator;
DO $$ DECLARE item record; BEGIN
    IF EXISTS (SELECT FROM pg_namespace WHERE nspname='commerce') THEN
        ALTER SCHEMA commerce OWNER TO legacy_migrator;
        FOR item IN SELECT tablename FROM pg_tables WHERE schemaname='commerce' LOOP
            EXECUTE format('ALTER TABLE commerce.%I OWNER TO legacy_migrator', item.tablename);
        END LOOP;
        GRANT USAGE ON SCHEMA commerce TO legacy_app;
        GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA commerce TO legacy_app;
        IF to_regclass('commerce.outbox') IS NOT NULL THEN
            REVOKE UPDATE, DELETE ON commerce.outbox FROM legacy_app;
        END IF;
        IF to_regclass('commerce.analytics_baselines') IS NOT NULL THEN
            REVOKE UPDATE, DELETE ON commerce.analytics_baselines FROM legacy_app;
            REVOKE INSERT, UPDATE, DELETE ON commerce.analytics_current FROM legacy_app;
        END IF;
    END IF;
    IF to_regclass('public.flyway_schema_history') IS NOT NULL THEN
        ALTER TABLE public.flyway_schema_history OWNER TO legacy_migrator;
    END IF;
END $$;
SQL
