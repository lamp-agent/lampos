BEGIN;

-- Keep the exact validated JSON representation, including schema bytes. The
-- generated references prevent orphan packages when a target is removed.
CREATE TABLE extension_packages (
    tenant_id text COLLATE "C" NOT NULL CHECK (tenant_id <> ''),
    scope_kind text NOT NULL CHECK (scope_kind IN ('agent','app')),
    scope_id text COLLATE "C" NOT NULL,
    package_id text COLLATE "C" NOT NULL CHECK (package_id <> ''),
    manifest json NOT NULL CHECK (json_typeof(manifest) = 'object'
        AND (manifest->>'id') IS NOT DISTINCT FROM package_id
        AND octet_length(manifest::text) <= 262144),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    agent_id text COLLATE "C" GENERATED ALWAYS AS
        (CASE WHEN scope_kind='agent' THEN scope_id END) STORED
        REFERENCES agent_definitions(id) ON DELETE CASCADE,
    app_id text GENERATED ALWAYS AS
        (CASE WHEN scope_kind='app' THEN scope_id END) STORED
        REFERENCES tenant_apps(id) ON DELETE CASCADE,
    CHECK (scope_kind <> 'app' OR tenant_id = 'app.' || scope_id),
    PRIMARY KEY (tenant_id,scope_kind,scope_id,package_id)
);
CREATE INDEX extension_packages_agent ON extension_packages(agent_id) WHERE agent_id IS NOT NULL;
CREATE INDEX extension_packages_app ON extension_packages(app_id) WHERE app_id IS NOT NULL;

-- Each process replaces its own public descriptor list atomically. Heartbeats
-- expire on the database clock even after SIGKILL or a node partition.
CREATE TABLE plugin_process_health (
    service_role text NOT NULL CHECK (octet_length(service_role) BETWEEN 1 AND 64),
    instance_id text NOT NULL CHECK (octet_length(instance_id) BETWEEN 1 AND 256),
    descriptors jsonb NOT NULL CHECK (jsonb_typeof(descriptors)='array'),
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (service_role,instance_id)
);
CREATE INDEX plugin_process_health_expiry ON plugin_process_health(expires_at);

COMMIT;
