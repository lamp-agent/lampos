BEGIN;

CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE users (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id bytea NOT NULL CHECK (octet_length(tenant_id) = 32),
    subject varchar(255) COLLATE "C" NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, subject)
);
CREATE TABLE dots (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL UNIQUE REFERENCES users,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE sessions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dot_id uuid NOT NULL REFERENCES dots,
    kind text NOT NULL CHECK (kind IN ('PRIMARY_DOT','TASK_SUBSESSION')),
    status text NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE','ARCHIVED')),
    title varchar(255) NOT NULL DEFAULT '',
    parent_session_id uuid,
    spawned_from_event_id uuid,
    latest_summary_event_id uuid,
    last_seq_no bigint NOT NULL DEFAULT 0 CHECK (last_seq_no >= 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (dot_id, id),
    FOREIGN KEY (dot_id, parent_session_id) REFERENCES sessions (dot_id, id),
    CHECK ((parent_session_id IS NULL) = (spawned_from_event_id IS NULL)),
    CHECK (parent_session_id <> id),
    CHECK (kind <> 'PRIMARY_DOT' OR (parent_session_id IS NULL AND status = 'ACTIVE'))
);
CREATE UNIQUE INDEX uk_dots_primary_session ON sessions(dot_id) WHERE kind = 'PRIMARY_DOT';
CREATE INDEX sessions_active_tasks ON sessions(dot_id, id) WHERE kind = 'TASK_SUBSESSION' AND status = 'ACTIVE';

CREATE TABLE session_events (
    id uuid PRIMARY KEY,
    session_id uuid NOT NULL REFERENCES sessions,
    seq_no bigint NOT NULL CHECK (seq_no > 0),
    modality text NOT NULL CHECK (modality IN ('TEXT','IMAGE','AUDIO_CALL','VIDEO_CALL','TOOL','COMPACTION_SUMMARY','SYSTEM')),
    role text NOT NULL CHECK (role IN ('user','assistant','tool','system')),
    text_content text NOT NULL DEFAULT '',
    media_attachments jsonb,
    tool_payload jsonb,
    input_tokens bigint NOT NULL DEFAULT 0 CHECK (input_tokens >= 0),
    output_tokens bigint NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
    call_id uuid,
    call_turn_id varchar(128) COLLATE "C",
    call_metadata jsonb,
    covered_through_seq_no bigint,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (session_id, seq_no),
    UNIQUE (session_id, id),
    UNIQUE (session_id, call_id, call_turn_id, role),
    CHECK ((call_id IS NULL) = (call_turn_id IS NULL)),
    CHECK (modality NOT IN ('AUDIO_CALL','VIDEO_CALL') OR call_id IS NOT NULL),
    CHECK ((modality = 'COMPACTION_SUMMARY') = (covered_through_seq_no IS NOT NULL)),
    CHECK (covered_through_seq_no > 0 AND covered_through_seq_no < seq_no)
);
ALTER TABLE sessions
    ADD FOREIGN KEY (parent_session_id, spawned_from_event_id) REFERENCES session_events (session_id, id),
    ADD FOREIGN KEY (id, latest_summary_event_id) REFERENCES session_events (session_id, id);

CREATE FUNCTION lamp_reject_event_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'session events are append-only' USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER events_append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON session_events
    FOR EACH STATEMENT EXECUTE FUNCTION lamp_reject_event_mutation();

CREATE FUNCTION lamp_guard_session() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF OLD.kind = 'PRIMARY_DOT' THEN
            RAISE EXCEPTION 'the primary session is permanent' USING ERRCODE = '23514';
        END IF;
        RETURN OLD;
    END IF;
    IF ROW(OLD.id, OLD.dot_id, OLD.kind, OLD.parent_session_id, OLD.spawned_from_event_id)
        IS DISTINCT FROM ROW(NEW.id, NEW.dot_id, NEW.kind, NEW.parent_session_id, NEW.spawned_from_event_id) THEN
        RAISE EXCEPTION 'session identity and lineage are immutable' USING ERRCODE = '23514';
    END IF;
    IF NEW.latest_summary_event_id IS DISTINCT FROM OLD.latest_summary_event_id AND NOT EXISTS (
        SELECT 1 FROM session_events e WHERE e.session_id = NEW.id AND e.id = NEW.latest_summary_event_id
            AND e.modality = 'COMPACTION_SUMMARY' AND e.seq_no <= NEW.last_seq_no
    ) THEN
        RAISE EXCEPTION 'invalid session summary pointer' USING ERRCODE = '23514';
    END IF;
    NEW.updated_at := now();
    RETURN NEW;
END;
$$;
CREATE TRIGGER sessions_guard BEFORE UPDATE OR DELETE ON sessions FOR EACH ROW EXECUTE FUNCTION lamp_guard_session();

CREATE TABLE memories (
    id uuid PRIMARY KEY,
    dot_id uuid NOT NULL REFERENCES dots,
    kind text NOT NULL DEFAULT 'FACT' CHECK (kind IN ('FACT','PREFERENCE')),
    content text NOT NULL,
    metadata jsonb NOT NULL DEFAULT '{}',
    embedding vector,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX memories_dot_cursor ON memories(dot_id, id);

CREATE TABLE artifacts (
    id uuid PRIMARY KEY,
    session_id uuid NOT NULL REFERENCES sessions,
    object_key text NOT NULL CHECK (object_key <> ''),
    content_type text NOT NULL CHECK (content_type <> ''),
    size_bytes bigint NOT NULL CHECK (size_bytes >= 0),
    sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    line_count bigint NOT NULL CHECK (line_count >= 0),
    metadata jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX artifacts_session ON artifacts(session_id, id);

CREATE TABLE eval_runs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL REFERENCES users,
    suite text NOT NULL,
    revision text NOT NULL,
    configuration jsonb NOT NULL,
    status text NOT NULL CHECK (status IN ('QUEUED','RUNNING','PASSED','FAILED','CANCELLED')),
    started_at timestamptz,
    finished_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX eval_runs_owner ON eval_runs(user_id, created_at);
CREATE TABLE eval_case_results (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id uuid NOT NULL REFERENCES eval_runs,
    case_id text NOT NULL,
    passed boolean NOT NULL,
    score double precision,
    evidence jsonb NOT NULL,
    ttft_us bigint CHECK (ttft_us >= 0),
    ttfa_us bigint CHECK (ttfa_us >= 0),
    duration_us bigint NOT NULL CHECK (duration_us >= 0),
    UNIQUE (run_id, case_id)
);

ALTER TABLE dots ADD CONSTRAINT dots_user_identity UNIQUE (user_id,id);
CREATE TABLE agent_runs (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL,
    tenant_subject bytea NOT NULL,
    dot_id uuid NOT NULL,
    session_id uuid NOT NULL,
    parent_session_id uuid,
    mode text NOT NULL CHECK (mode IN ('immediate','queued')),
    dispatch_limit integer CHECK (dispatch_limit>=0),
    enqueue_no bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    status text NOT NULL DEFAULT 'QUEUED'
        CHECK (status IN ('QUEUED','RUNNING','WAITING_REMOTE_JOB','WAITING_TIMER','WAITING_APPROVAL','COMPLETED','FAILED','CANCELED')),
    input jsonb NOT NULL,
    run_overrides jsonb NOT NULL DEFAULT '{}',
    lease_owner text,
    lease_epoch bigint NOT NULL DEFAULT 0 CHECK (lease_epoch>=0),
    lease_expires_at timestamptz,
    checkpoint_step integer NOT NULL DEFAULT 0 CHECK (checkpoint_step>=0),
    checkpoint jsonb,
    pending_remote_job_id text,
    wake_at timestamptz,
    last_error text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (user_id,dot_id) REFERENCES dots (user_id,id),
    FOREIGN KEY (dot_id,session_id) REFERENCES sessions (dot_id,id),
    FOREIGN KEY (dot_id,parent_session_id) REFERENCES sessions (dot_id,id),
    UNIQUE (session_id,id),
    CHECK ((status='RUNNING')=(lease_owner IS NOT NULL)),
    CHECK ((lease_owner IS NULL)=(lease_expires_at IS NULL))
);
CREATE INDEX agent_runs_session_order ON agent_runs (session_id,enqueue_no);
CREATE INDEX agent_runs_active_session ON agent_runs (session_id,enqueue_no)
    WHERE status NOT IN ('COMPLETED','FAILED','CANCELED');
CREATE INDEX agent_runs_active_parent ON agent_runs (parent_session_id,enqueue_no)
    WHERE mode='queued' AND status NOT IN ('COMPLETED','FAILED','CANCELED');
CREATE INDEX agent_runs_claim ON agent_runs (enqueue_no)
    WHERE status IN ('QUEUED','RUNNING');
CREATE INDEX agent_runs_worker_slots ON agent_runs (status,mode)
    WHERE dispatch_limit IS NOT NULL AND status IN ('QUEUED','RUNNING');

-- Stream sequence allocation rolls back together with journal insertion. A
-- PostgreSQL sequence would leave gaps on failed transactions and restarts.
CREATE TABLE session_stream_heads (
    session_id uuid PRIMARY KEY REFERENCES sessions,
    last_seq bigint NOT NULL CHECK (last_seq>0)
);
CREATE TABLE run_stream_events (
    session_id uuid NOT NULL,
    seq_no bigint NOT NULL CHECK (seq_no>0),
    run_id uuid NOT NULL,
    event_type varchar(128) NOT NULL,
    data jsonb,
    PRIMARY KEY (session_id,seq_no),
    FOREIGN KEY (session_id,run_id) REFERENCES agent_runs (session_id,id)
);

CREATE TABLE auth_spent_bootstrap (
    digest bytea PRIMARY KEY CHECK (octet_length(digest) = 32),
    consumed_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE auth_refresh_grants (
    digest bytea PRIMARY KEY CHECK (octet_length(digest) = 32),
    tenant_subject text NOT NULL,
    user_subject text NOT NULL,
    expires_at timestamptz NOT NULL
);
CREATE INDEX auth_refresh_expiry ON auth_refresh_grants(expires_at);

COMMIT;
