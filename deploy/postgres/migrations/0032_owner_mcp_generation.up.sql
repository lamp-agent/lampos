BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=31) THEN
        RAISE EXCEPTION 'migration 0032 requires schema version 31';
    END IF;
END $$;

-- Pre-0032 preferences did not authorize live connections. Leave those rows
-- unarmed until their owner explicitly confirms the new registration flow.
ALTER TABLE owner_mcp_servers ADD COLUMN generation uuid;
-- An older writer can still edit preferences during a rolling upgrade.
-- It cannot carry an existing consent over to different settings.
CREATE FUNCTION lamp_guard_mcp_generation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.generation IS NOT DISTINCT FROM OLD.generation
       AND (NEW.endpoint,NEW.agent_ids) IS DISTINCT FROM (OLD.endpoint,OLD.agent_ids) THEN
        NEW.generation = NULL;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_mcp_generation BEFORE UPDATE ON owner_mcp_servers
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_mcp_generation();

UPDATE lamp_schema_version SET version=32 WHERE id=1 AND version=31;
COMMIT;
