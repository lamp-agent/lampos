BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=27) THEN
        RAISE EXCEPTION 'migration 0028 requires schema version 27';
    END IF;
END $$;

ALTER TABLE evolution_candidates DROP CONSTRAINT evolution_candidates_ordinal_check,
    ADD CONSTRAINT evolution_candidates_ordinal_check CHECK (ordinal BETWEEN 1 AND 9);

UPDATE lamp_schema_version SET version=28 WHERE id=1 AND version=27;
COMMIT;
