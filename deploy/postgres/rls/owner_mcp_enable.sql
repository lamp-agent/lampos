-- Optional, after draining all pre-pilot readers and writers. Use the table
-- owner in the target schema, never a superuser or a BYPASSRLS role.
BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '30s';
LOCK TABLE owner_mcp_servers IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid
        JOIN pg_roles r ON r.oid=c.relowner
        WHERE n.nspname=current_schema() AND c.oid='owner_mcp_servers'::regclass
          AND r.rolname=current_user AND NOT r.rolsuper AND NOT r.rolbypassrls
          AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
          AND NOT EXISTS (SELECT FROM pg_policy WHERE polrelid=c.oid)
    ) OR NOT current_setting('row_security')::boolean
      OR nullif(current_setting('lamp.mcp_owner_id', true), '') IS NOT NULL THEN
        RAISE EXCEPTION 'expected an unscoped, non-bypass owner and an unmanaged owner_mcp_servers in the current schema';
    END IF;
END $$;

-- The permissive policy supplies access only to this owner. The restrictive
-- policy keeps other permissive policies from expanding it and rechecks
-- erasure on each statement, even after an earlier owner lookup.
CREATE POLICY lamp_mcp_owner_v1 ON owner_mcp_servers AS PERMISSIVE FOR ALL
    USING (user_id = nullif(current_setting('lamp.mcp_owner_id', true), '')::uuid)
    WITH CHECK (user_id = nullif(current_setting('lamp.mcp_owner_id', true), '')::uuid);
CREATE POLICY lamp_mcp_active_v1 ON owner_mcp_servers AS RESTRICTIVE FOR ALL
    USING (user_id = (SELECT id FROM users
        WHERE id = nullif(current_setting('lamp.mcp_owner_id', true), '')::uuid AND NOT erasing))
    WITH CHECK (user_id = (SELECT id FROM users
        WHERE id = nullif(current_setting('lamp.mcp_owner_id', true), '')::uuid AND NOT erasing));

ALTER TABLE owner_mcp_servers ENABLE ROW LEVEL SECURITY;
ALTER TABLE owner_mcp_servers FORCE ROW LEVEL SECURITY;
DO $$
BEGIN
    IF NOT row_security_active('owner_mcp_servers'::regclass)
       OR EXISTS (SELECT FROM owner_mcp_servers) THEN
        RAISE EXCEPTION 'MCP owner policy did not take effect';
    END IF;
END $$;
COMMIT;
