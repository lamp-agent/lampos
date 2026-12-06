BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF to_regclass(format('%I.lamp_schema_version',current_schema())) IS NULL
       OR NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=25) THEN
        RAISE EXCEPTION 'migration 0026 requires schema version 25';
    END IF;
END $$;

ALTER TABLE edge_workspace_mounts
    DROP CONSTRAINT edge_workspace_mounts_exec_policy_check,
    ADD COLUMN capabilities jsonb NOT NULL DEFAULT '{"read":true,"write":false,"exec":false}'::jsonb,
    ADD CONSTRAINT edge_mount_capabilities CHECK (
        jsonb_typeof(capabilities)='object'
        AND capabilities @> '{"read":true}'::jsonb
        AND capabilities ?& ARRAY['write','exec']
        AND jsonb_typeof(capabilities->'write')='boolean'
        AND jsonb_typeof(capabilities->'exec')='boolean'
        AND jsonb_typeof(COALESCE(capabilities->'preview_ports','[]'))='array'
        AND jsonb_array_length(COALESCE(capabilities->'preview_ports','[]'))<=64
        AND exec_policy=CASE WHEN capabilities @> '{"write":true}'::jsonb
                              OR capabilities @> '{"exec":true}'::jsonb
                              OR jsonb_array_length(COALESCE(capabilities->'preview_ports','[]'))>0
                        THEN 'LOCAL_OPT_IN' ELSE 'READ_ONLY' END
    );

-- The default also assigns a positive revision to migrated bindings.
ALTER TABLE sessions ADD COLUMN edge_binding_revision bigint NOT NULL DEFAULT 1;
CREATE FUNCTION lamp_advance_edge_binding_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.edge_binding_revision := OLD.edge_binding_revision + 1;
    RETURN NEW;
END $$;
CREATE TRIGGER advance_edge_binding_revision BEFORE UPDATE OF target_edge_device_id,target_mount_id ON sessions
    FOR EACH ROW WHEN (OLD.target_edge_device_id IS DISTINCT FROM NEW.target_edge_device_id
                       OR OLD.target_mount_id IS DISTINCT FROM NEW.target_mount_id)
    EXECUTE FUNCTION lamp_advance_edge_binding_revision();

UPDATE lamp_schema_version SET version=26 WHERE id=1 AND version=25;
COMMIT;
