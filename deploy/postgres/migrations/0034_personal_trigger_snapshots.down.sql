BEGIN;
SET LOCAL lock_timeout = '5s';
-- Keep a concurrent opt-in from slipping between the guard and DROP COLUMN.
LOCK TABLE triggers IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=34) THEN
        RAISE EXCEPTION 'migration 0034 rollback requires schema version 34';
    END IF;
    IF EXISTS (SELECT FROM triggers WHERE status='ACTIVE' AND snapshot IS NOT NULL) THEN
        RAISE EXCEPTION 'detach or cancel scheduled snapshots before rollback';
    END IF;
END $$;
ALTER TABLE triggers DROP COLUMN snapshot;
UPDATE lamp_schema_version SET version=33 WHERE id=1 AND version=34;
COMMIT;
