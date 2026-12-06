BEGIN;

CREATE TABLE computer_cluster_sandboxes (
    sandbox_id text PRIMARY KEY,
    owner_tenant text COLLATE "C" NOT NULL,
    owner_user text COLLATE "C" NOT NULL,
    tier text NOT NULL CHECK (tier IN ('HOT','WARM','COLD')),
    phase text NOT NULL DEFAULT '' CONSTRAINT computer_cluster_sandboxes_phase_v2 CHECK (phase IN ('','waking','pausing','evicting','resetting')),
    gc_pending boolean NOT NULL DEFAULT false,
    last_activity timestamptz NOT NULL,
    warm_at timestamptz,
    next_check timestamptz,
    record jsonb NOT NULL,
    UNIQUE (owner_tenant,owner_user)
);
CREATE INDEX computer_cluster_sandboxes_hot_idle ON computer_cluster_sandboxes(last_activity) WHERE tier='HOT';
CREATE INDEX computer_cluster_sandboxes_warm_idle ON computer_cluster_sandboxes(warm_at) WHERE tier='WARM';
CREATE INDEX computer_cluster_sandboxes_node_cache ON computer_cluster_sandboxes((record->'current'->>'node_id'),warm_at,sandbox_id) WHERE tier='WARM' AND phase='';
CREATE INDEX computer_cluster_sandboxes_unfinished ON computer_cluster_sandboxes(next_check) WHERE phase<>'' OR gc_pending;
CREATE TABLE computer_sandbox_visits (
    sandbox_id text NOT NULL,
    visit_id text NOT NULL,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY(sandbox_id,visit_id)
);
CREATE INDEX computer_sandbox_visits_expiry ON computer_sandbox_visits(expires_at);

CREATE TABLE computer_nodes (
    node_id text COLLATE "C" PRIMARY KEY,
    cpu_capacity bigint NOT NULL CHECK (cpu_capacity >= 0),
    memory_capacity bigint NOT NULL CHECK (memory_capacity >= 0),
    disk_capacity bigint NOT NULL CHECK (disk_capacity >= 0),
    other_cpu bigint NOT NULL CHECK (other_cpu BETWEEN 0 AND cpu_capacity),
    other_memory bigint NOT NULL CHECK (other_memory BETWEEN 0 AND memory_capacity),
    other_disk bigint NOT NULL CHECK (other_disk BETWEEN 0 AND disk_capacity),
    active_sandboxes bigint NOT NULL CHECK (active_sandboxes >= 0),
    reserved_cpu bigint NOT NULL DEFAULT 0 CHECK (reserved_cpu >= 0),
    reserved_memory bigint NOT NULL DEFAULT 0 CHECK (reserved_memory >= 0),
    reserved_disk bigint NOT NULL DEFAULT 0 CHECK (reserved_disk >= 0),
    reservations bigint NOT NULL DEFAULT 0 CHECK (reservations >= 0),
    draining boolean NOT NULL DEFAULT false,
    last_heartbeat timestamptz NOT NULL
);
CREATE INDEX computer_nodes_available ON computer_nodes(last_heartbeat) WHERE NOT draining;

-- Keep released receipts so a late retry cannot recreate an old generation.
CREATE TABLE computer_reservations (
    owner_key bytea NOT NULL CHECK (octet_length(owner_key)=32),
    sandbox_id text COLLATE "C" NOT NULL,
    operation_id text COLLATE "C" NOT NULL,
    node_id text COLLATE "C" NOT NULL REFERENCES computer_nodes(node_id),
    preferred_node text COLLATE "C" NOT NULL,
    avoid_node text COLLATE "C" NOT NULL DEFAULT '',
    cpu bigint NOT NULL CHECK (cpu >= 0),
    memory_bytes bigint NOT NULL CHECK (memory_bytes >= 0),
    disk_bytes bigint NOT NULL CHECK (disk_bytes >= 0),
    released boolean NOT NULL DEFAULT false,
    PRIMARY KEY (owner_key, sandbox_id, operation_id)
);
CREATE INDEX computer_reservations_active_node ON computer_reservations(node_id) WHERE NOT released;

CREATE TABLE computer_pool_policies (
    fleet text PRIMARY KEY,
    config_hash text NOT NULL
);

CREATE TABLE computer_pool_slots (
    id text PRIMARY KEY,
    fleet text NOT NULL,
    node_id text NOT NULL DEFAULT '',
    state text NOT NULL CHECK (state IN ('building','ready','leased','retiring','released')),
    operation_id text NOT NULL,
    owner_tenant text NOT NULL DEFAULT '',
    owner_user text NOT NULL DEFAULT '',
    lease_key text NOT NULL DEFAULT '',
    changed_at timestamptz NOT NULL DEFAULT now(),
    generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    not_before timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX computer_pool_slots_by_state ON computer_pool_slots(fleet,state,node_id) WHERE state<>'released';
CREATE INDEX computer_pool_slots_due ON computer_pool_slots(fleet,state,not_before);
CREATE INDEX computer_pool_slots_ready ON computer_pool_slots(fleet,id) WHERE state='ready';
CREATE UNIQUE INDEX computer_pool_slots_lease ON computer_pool_slots(fleet,owner_tenant,owner_user,lease_key) WHERE lease_key<>'';

CREATE TABLE computer_reset_receipts (
    sandbox_id text NOT NULL REFERENCES computer_cluster_sandboxes(sandbox_id),
    operation_hash bytea NOT NULL CHECK (octet_length(operation_hash)=32),
    PRIMARY KEY(sandbox_id,operation_hash)
);

COMMIT;
