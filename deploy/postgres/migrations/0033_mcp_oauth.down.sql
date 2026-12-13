BEGIN;
SET LOCAL lock_timeout = '5s';
-- Serialize the grant check and removal of revoked rows with late callbacks.
LOCK TABLE user_oauth_connections IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=33) THEN
        RAISE EXCEPTION 'migration 0033 rollback requires schema version 33';
    END IF;
    IF EXISTS (SELECT FROM user_oauth_connections WHERE mcp_binding IS NOT NULL AND status='ACTIVE') THEN
        RAISE EXCEPTION 'revoke active MCP grants before rollback';
    END IF;
END $$;
DELETE FROM user_oauth_connections WHERE mcp_binding IS NOT NULL AND status='REVOKED';
ALTER TABLE user_oauth_connections
    DROP CONSTRAINT oauth_provider_binding,
    DROP COLUMN mcp_binding,
    ADD CONSTRAINT user_oauth_connections_provider_check
        CHECK (provider IN ('github','google','notion','slack','linear'));
UPDATE lamp_schema_version SET version=32 WHERE id=1 AND version=33;
COMMIT;
