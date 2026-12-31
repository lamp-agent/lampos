BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=45 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0045 rollback requires schema version 45';
    END IF;
END $$;

DROP INDEX evolution_creator_history;

ALTER TABLE lamp_schema_version ALTER COLUMN min_binary_version SET DEFAULT 43;
UPDATE lamp_schema_version SET version=44,min_binary_version=43 WHERE id=1 AND version=45;
COMMIT;
