BEGIN;

ALTER TABLE agent_versions DROP CONSTRAINT agent_versions_sandbox_policy_check,
    ADD CONSTRAINT agent_versions_sandbox_policy_check CHECK (sandbox_policy IN ('NONE','EPHEMERAL_ONLY','PERSONAL_COMPUTER','CLIENT_EDGE','HYBRID_EDGE_CLOUD'));
CREATE TABLE edge_devices (
    id varchar(36) COLLATE "C" PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES users(id),
    tenant_subject text NOT NULL,
    device_name varchar(128) NOT NULL,
    os_arch varchar(64) NOT NULL,
    ed25519_public_key bytea NOT NULL UNIQUE CHECK (octet_length(ed25519_public_key)=32),
    status varchar(8) NOT NULL DEFAULT 'ACTIVE' CHECK(status IN ('ACTIVE','REVOKED')),
    last_seen_at timestamptz,
    connected_gateway_id varchar(255),
    connection_id varchar(255),
    online_until timestamptz,
    online_mount_id varchar(36) COLLATE "C",
    created_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(user_id,id),
    CHECK ((connected_gateway_id IS NULL)=(connection_id IS NULL) AND (online_until IS NULL)=(connection_id IS NULL)
        AND (online_mount_id IS NULL)=(connection_id IS NULL) AND (status='ACTIVE' OR connection_id IS NULL))
);
CREATE TABLE edge_pair_capacity (
    id integer PRIMARY KEY CHECK (id=1)
);
INSERT INTO edge_pair_capacity(id) VALUES(1);
CREATE TABLE edge_pair_requests (
    handle_hash bytea PRIMARY KEY CHECK(octet_length(handle_hash)=32),
    user_code_hash bytea NOT NULL UNIQUE CHECK(octet_length(user_code_hash)=32),
    device_id varchar(36) COLLATE "C" NOT NULL UNIQUE,
    device_name varchar(128) NOT NULL,
    os_arch varchar(64) NOT NULL,
    ed25519_public_key bytea NOT NULL CHECK(octet_length(ed25519_public_key)=32),
    approved boolean NOT NULL DEFAULT false,
    approved_user_id uuid REFERENCES users(id),
    tenant_subject text,
    CHECK (approved=(approved_user_id IS NOT NULL) AND approved=(tenant_subject IS NOT NULL)),
    expires_at timestamptz NOT NULL
);
CREATE INDEX edge_pair_expiration ON edge_pair_requests(expires_at);
CREATE TABLE edge_workspace_mounts (
    id varchar(36) COLLATE "C" PRIMARY KEY,
    device_id varchar(36) COLLATE "C" NOT NULL,
    user_id uuid NOT NULL,
    alias varchar(64) COLLATE "C" NOT NULL,
    root_path_display varchar(256) NOT NULL,
    exec_policy varchar(24) NOT NULL CHECK(exec_policy='READ_ONLY'),
    status varchar(8) NOT NULL DEFAULT 'ACTIVE' CHECK(status IN ('ACTIVE','REVOKED')),
    created_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(device_id,alias),
    UNIQUE(device_id,id),
    FOREIGN KEY(user_id,device_id) REFERENCES edge_devices(user_id,id)
);
CREATE INDEX edge_mounts_owner ON edge_workspace_mounts(user_id,device_id);
ALTER TABLE edge_devices ADD CONSTRAINT edge_presence_mount_fk
    FOREIGN KEY(id,online_mount_id) REFERENCES edge_workspace_mounts(device_id,id);
ALTER TABLE sessions
    ADD COLUMN target_edge_device_id varchar(36) COLLATE "C",
    ADD COLUMN target_mount_id varchar(36) COLLATE "C",
    ADD CONSTRAINT edge_session_target_pair CHECK ((target_mount_id IS NULL)=(target_edge_device_id IS NULL)),
    ADD CONSTRAINT edge_session_target_fk FOREIGN KEY(target_edge_device_id,target_mount_id) REFERENCES edge_workspace_mounts(device_id,id);
CREATE INDEX edge_session_target_lookup ON sessions(target_edge_device_id,target_mount_id) WHERE target_mount_id IS NOT NULL;
CREATE FUNCTION lamp_guard_edge_binding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.target_mount_id IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM edge_workspace_mounts m JOIN dots d ON d.user_id=m.user_id
         WHERE d.id=NEW.dot_id AND m.device_id=NEW.target_edge_device_id AND m.id=NEW.target_mount_id
    ) THEN
        RAISE EXCEPTION 'edge session owner mismatch' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER edge_binding_owner BEFORE INSERT OR UPDATE OF target_edge_device_id,target_mount_id,dot_id ON sessions
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_edge_binding();

COMMIT;
