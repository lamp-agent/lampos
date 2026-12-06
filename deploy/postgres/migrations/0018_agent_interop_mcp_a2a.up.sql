BEGIN;

-- Never grant exposure merely because an Agent has been published. A NULL
-- application override inherits the Agent; an explicit object narrows it.
ALTER TABLE agent_definitions ADD COLUMN interop_config jsonb NOT NULL DEFAULT
 '{"mcp_server_enabled":false,"a2a_enabled":false,"external_caller_trust_level":"UNTRUSTED_EXTERNAL","exposed_skills_summary":[],"rate_limit_rpm":60,"prompts":[]}'
 CHECK(jsonb_typeof(interop_config)='object');
ALTER TABLE tenant_apps ADD COLUMN interop_config jsonb CHECK(jsonb_typeof(interop_config)='object');

-- One bounded fixed-window counter per Agent, plus one per authorized app.
-- The two counters are charged atomically across replicas and protocols.
CREATE TABLE interop_rate_limits (
    agent_id varchar(64) COLLATE "C" NOT NULL REFERENCES agent_definitions(id) ON DELETE CASCADE,
    app_id text NOT NULL CHECK(app_id='' OR app_id ~ '^[a-z][a-z0-9-]{0,63}$'),
    window_start timestamptz NOT NULL,
    used integer NOT NULL CHECK(used BETWEEN 1 AND 10000),
    PRIMARY KEY(agent_id,app_id)
);

CREATE INDEX run_task_events ON run_stream_events(run_id,seq_no);

-- Reserve the scoped protocol identifier before calling the idempotent
-- runtime. A retry completes a reservation interrupted by process loss.
CREATE TABLE interop_tasks (
    scope_key text NOT NULL CHECK (scope_key ~ '^[0-9a-f]{64}$'),
    tenant_id text NOT NULL,
    user_id text NOT NULL,
    app_id text NOT NULL,
    actor_id text NOT NULL,
    actor_type text NOT NULL,
    agent_id text NOT NULL,
    protocol text NOT NULL CHECK (protocol IN ('a2a','mcp')),
    task_id text NOT NULL CHECK (octet_length(task_id) BETWEEN 1 AND 256),
    request_hash bytea NOT NULL CHECK (octet_length(request_hash) = 32),
    session_id uuid,
    run_id uuid,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (scope_key,task_id),
    CHECK ((session_id IS NULL) = (run_id IS NULL)),
    FOREIGN KEY (session_id,run_id) REFERENCES agent_runs(session_id,id)
);
CREATE UNIQUE INDEX interop_tasks_run ON interop_tasks(run_id) WHERE run_id IS NOT NULL;
CREATE INDEX interop_tasks_sessions ON interop_tasks(scope_key,session_id,created_at DESC) WHERE run_id IS NOT NULL;

-- Every push is scoped to one A2A task and one callback generation. The
-- queue contains neither a signing secret nor a caller-controlled destination.
CREATE TABLE a2a_push_configs (
    run_id uuid PRIMARY KEY,
    session_id uuid NOT NULL,
    scope_key text NOT NULL CHECK (scope_key ~ '^[a-f0-9]{64}$'),
    task_id text NOT NULL CHECK (task_id <> ''),
    push_id uuid UNIQUE NOT NULL DEFAULT gen_random_uuid(),
    endpoint text NOT NULL CHECK (length(endpoint) BETWEEN 9 AND 2048 AND endpoint LIKE 'https://%'),
    signing_key bytea NOT NULL CHECK (octet_length(signing_key) BETWEEN 32 AND 256),
    FOREIGN KEY(session_id, run_id) REFERENCES agent_runs(session_id, id)
);
ALTER TABLE outbox_events
    ADD COLUMN a2a_push_id uuid,
    ALTER COLUMN app_id DROP NOT NULL,
    ADD CONSTRAINT outbox_destination_kind CHECK (
        (a2a_push_id IS NULL AND app_id IS NOT NULL) OR
        (a2a_push_id IS NOT NULL AND endpoint='' AND external_session_key='' AND trigger_external_message_id='')
    );

-- Called both by the producing transaction and after a subscription is
-- installed under the run row lock. A task can finish before registration.
CREATE FUNCTION lamp_enqueue_a2a_push(r agent_runs) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    push_event_kind text;
    phase text;
BEGIN
    CASE r.status
        WHEN 'COMPLETED' THEN push_event_kind := 'run.completed'; phase := 'completed';
        WHEN 'FAILED', 'QUARANTINED_POISON_PILL' THEN push_event_kind := 'run.failed'; phase := 'failed';
        WHEN 'CANCELED' THEN push_event_kind := 'run.canceled'; phase := 'canceled';
        WHEN 'WAITING_USER_INPUT' THEN push_event_kind := 'interaction.ask_user'; phase := 'input-required';
        WHEN 'WAITING_APPROVAL' THEN push_event_kind := 'interaction.hitl_required'; phase := 'input-required';
        ELSE RETURN;
    END CASE;
    INSERT INTO outbox_events (a2a_push_id, app_id, agent_id, session_id, external_session_key,
                               trigger_external_message_id, run_id, event_type, payload, endpoint)
    SELECT p.push_id, s.app_id, s.agent_id, s.id, '', '', r.id, push_event_kind,
           jsonb_build_object('id', p.task_id, 'sessionId', s.id,
               'status', jsonb_build_object('state', phase, 'timestamp', r.updated_at)), ''
    FROM a2a_push_configs p JOIN sessions s ON s.id=p.session_id
    WHERE p.run_id=r.id AND p.session_id=r.session_id;
END $$;

CREATE FUNCTION lamp_capture_a2a_push() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM lamp_enqueue_a2a_push(NEW);
    RETURN NULL;
END $$;
CREATE TRIGGER run_a2a_push AFTER UPDATE OF status ON agent_runs FOR EACH ROW
WHEN (OLD.status IS DISTINCT FROM NEW.status AND NEW.status IN
 ('COMPLETED','FAILED','CANCELED','QUARANTINED_POISON_PILL','WAITING_USER_INPUT','WAITING_APPROVAL'))
EXECUTE FUNCTION lamp_capture_a2a_push();

COMMIT;
