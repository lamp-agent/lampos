BEGIN;

DO $$ BEGIN
    LOCK TABLE sessions,edge_workspace_mounts,edge_devices,edge_pair_requests IN ACCESS EXCLUSIVE MODE;
    IF EXISTS(SELECT 1 FROM edge_devices WHERE status='ACTIVE') OR EXISTS(SELECT 1 FROM sessions WHERE target_mount_id IS NOT NULL)
       OR EXISTS(SELECT 1 FROM agent_versions WHERE sandbox_policy IN ('CLIENT_EDGE','HYBRID_EDGE_CLOUD'))
       OR EXISTS(SELECT 1 FROM edge_pair_requests p WHERE p.expires_at>CURRENT_TIMESTAMP
                  AND NOT EXISTS(SELECT 1 FROM edge_devices d WHERE d.ed25519_public_key=p.ed25519_public_key)) THEN
        RAISE EXCEPTION 'revoke device registrations, detach sessions and expire pairing requests before downgrade' USING ERRCODE='55000';
    END IF;
    DROP TRIGGER edge_binding_owner ON sessions;
    DROP FUNCTION lamp_guard_edge_binding();
    ALTER TABLE sessions DROP COLUMN target_edge_device_id, DROP COLUMN target_mount_id;
    ALTER TABLE edge_devices DROP CONSTRAINT edge_presence_mount_fk;
    DROP TABLE edge_workspace_mounts, edge_pair_requests, edge_devices,edge_pair_capacity;
    ALTER TABLE agent_versions DROP CONSTRAINT agent_versions_sandbox_policy_check,
        ADD CONSTRAINT agent_versions_sandbox_policy_check CHECK (sandbox_policy IN ('NONE','EPHEMERAL_ONLY','PERSONAL_COMPUTER'));
END $$;

COMMIT;
