BEGIN;
SET LOCAL lock_timeout = '5s';
LOCK TABLE owner_mcp_servers IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=32) THEN
        RAISE EXCEPTION 'rollback 0032 requires schema version 32';
    END IF;
    IF EXISTS (SELECT FROM owner_mcp_servers WHERE generation IS NOT NULL) THEN
        RAISE EXCEPTION 'remove active MCP installations before rollback';
    END IF;
END $$;

DROP TRIGGER guard_mcp_generation ON owner_mcp_servers;
DROP FUNCTION lamp_guard_mcp_generation();
ALTER TABLE owner_mcp_servers DROP COLUMN generation;

UPDATE lamp_schema_version SET version=31 WHERE id=1 AND version=32;
COMMIT;
