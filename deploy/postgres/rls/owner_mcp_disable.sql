-- Restore the pre-pilot state only when no other policies are installed.
BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '30s';
LOCK TABLE owner_mcp_servers IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname=current_schema() AND c.oid='owner_mcp_servers'::regclass
          AND pg_get_userbyid(c.relowner)=current_user AND c.relrowsecurity AND c.relforcerowsecurity
          AND (SELECT count(*) FROM pg_policy p WHERE p.polrelid=c.oid) = 2
          AND (SELECT count(*) FROM pg_policy p WHERE p.polrelid=c.oid
               AND ((p.polname='lamp_mcp_owner_v1' AND p.polpermissive)
                 OR (p.polname='lamp_mcp_active_v1' AND NOT p.polpermissive))) = 2
    ) THEN
        RAISE EXCEPTION 'expected only the two managed MCP policies in the current schema';
    END IF;
END $$;
ALTER TABLE owner_mcp_servers DISABLE ROW LEVEL SECURITY;
ALTER TABLE owner_mcp_servers NO FORCE ROW LEVEL SECURITY;
DROP POLICY lamp_mcp_active_v1 ON owner_mcp_servers;
DROP POLICY lamp_mcp_owner_v1 ON owner_mcp_servers;
COMMIT;
