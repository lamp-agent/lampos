BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=28) THEN
        RAISE EXCEPTION 'rollback 0028 requires schema version 28';
    END IF;
    IF EXISTS (SELECT FROM evolution_candidates WHERE ordinal > 3) THEN
        RAISE EXCEPTION 'rollback 0028 would invalidate saved candidate generations';
    END IF;
END $$;

ALTER TABLE evolution_candidates DROP CONSTRAINT evolution_candidates_ordinal_check,
    ADD CONSTRAINT evolution_candidates_ordinal_check CHECK (ordinal BETWEEN 1 AND 3);

UPDATE lamp_schema_version SET version=27 WHERE id=1 AND version=28;
COMMIT;
