BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=30) THEN
        RAISE EXCEPTION 'rollback 0030 requires schema version 30';
    END IF;
END $$;
DROP TABLE owner_mcp_servers;
UPDATE lamp_schema_version SET version=29 WHERE id=1 AND version=30;
COMMIT;
