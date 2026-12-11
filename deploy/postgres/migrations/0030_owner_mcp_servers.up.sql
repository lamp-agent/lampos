BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=29) THEN
        RAISE EXCEPTION 'migration 0030 requires schema version 29';
    END IF;
END $$;

CREATE TABLE owner_mcp_servers (
    user_id uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    server_id text NOT NULL CHECK (server_id ~ '^[a-z][a-z0-9-]{0,63}$'),
    endpoint text NOT NULL CHECK (octet_length(endpoint) <= 2048),
    agent_ids jsonb NOT NULL CHECK (jsonb_typeof(agent_ids) = 'array' AND jsonb_array_length(agent_ids) <= 32),
    PRIMARY KEY (user_id, server_id)
);
CREATE TRIGGER erasure_owner_mcp_server BEFORE INSERT OR UPDATE ON owner_mcp_servers
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('user');

UPDATE lamp_schema_version SET version=30 WHERE id=1 AND version=29;
COMMIT;
