-- Runtime receipt/state access must not allow tampering with migration bookkeeping.
-- Test fixtures may keep Flyway history in public; production uses indexing.
DO $$ BEGIN
  IF to_regclass('indexing.flyway_schema_history') IS NOT NULL THEN
    REVOKE ALL ON TABLE indexing.flyway_schema_history FROM index_app;
  END IF;
END $$;
