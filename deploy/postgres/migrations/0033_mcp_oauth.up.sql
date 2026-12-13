BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=32) THEN
        RAISE EXCEPTION 'migration 0033 requires schema version 32';
    END IF;
END $$;

-- A personal MCP account is separate from the SaaS connector of the same
-- name. Its grant is scoped to the exact approved OAuth client and resource.
ALTER TABLE user_oauth_connections
    ADD COLUMN mcp_binding text,
    DROP CONSTRAINT user_oauth_connections_provider_check,
    ADD CONSTRAINT oauth_provider_binding CHECK (
        (provider IN ('github','google','notion','slack','linear') AND mcp_binding IS NULL)
        OR (provider ~ '^mcp[.][a-z][a-z0-9-]{0,19}$' AND account_label=''
            AND mcp_binding IS NOT NULL AND mcp_binding ~ '^[a-f0-9]{64}$')
    ) NOT VALID;
UPDATE lamp_schema_version SET version=33 WHERE id=1 AND version=32;
COMMIT;
