-- Run without any owner context using each actual service role.
BEGIN READ ONLY;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '30s';
DO $$
BEGIN
    IF NOT current_setting('row_security')::boolean OR NOT EXISTS (
        SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname=current_schema() AND c.oid='owner_mcp_servers'::regclass
          AND c.relrowsecurity AND c.relforcerowsecurity AND row_security_active(c.oid)
          AND (SELECT count(*) FROM pg_policy p WHERE p.polrelid=c.oid) = 2
          AND (SELECT count(*) FROM pg_policy p WHERE p.polrelid=c.oid
               AND p.polcmd='*' AND p.polqual IS NOT NULL AND p.polwithcheck IS NOT NULL
               AND ((p.polname='lamp_mcp_owner_v1' AND p.polpermissive)
                 OR (p.polname='lamp_mcp_active_v1' AND NOT p.polpermissive))) = 2
    ) OR nullif(current_setting('lamp.mcp_owner_id', true), '') IS NOT NULL THEN
        RAISE EXCEPTION 'expected both managed MCP policies and a role subject to row security';
    END IF;
    IF EXISTS (SELECT FROM owner_mcp_servers) THEN
        RAISE EXCEPTION 'unscoped MCP registrations visible';
    END IF;
END $$;
COMMIT;
