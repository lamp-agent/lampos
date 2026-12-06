BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF to_regclass(format('%I.lamp_schema_version',current_schema())) IS NULL
       OR NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=26) THEN
        RAISE EXCEPTION 'rollback 0026 requires schema version 26';
    END IF;
END $$;

-- Older binaries recognize only read-only devices. Fence live connections
-- before removing per-mount capabilities.
LOCK TABLE edge_devices, edge_workspace_mounts IN ACCESS EXCLUSIVE MODE;
UPDATE edge_devices SET connected_gateway_id=NULL,connection_id=NULL,online_mount_id=NULL,online_until=NULL
    WHERE connection_id IS NOT NULL;
DROP TRIGGER advance_edge_binding_revision ON sessions;
DROP FUNCTION lamp_advance_edge_binding_revision();
ALTER TABLE sessions DROP COLUMN edge_binding_revision;
ALTER TABLE edge_workspace_mounts DROP CONSTRAINT edge_mount_capabilities, DROP COLUMN capabilities;
UPDATE edge_workspace_mounts SET exec_policy='READ_ONLY',updated_at=clock_timestamp() WHERE exec_policy<>'READ_ONLY';
ALTER TABLE edge_workspace_mounts ADD CONSTRAINT edge_workspace_mounts_exec_policy_check CHECK (exec_policy='READ_ONLY');

UPDATE lamp_schema_version SET version=25 WHERE id=1 AND version=26;
COMMIT;
