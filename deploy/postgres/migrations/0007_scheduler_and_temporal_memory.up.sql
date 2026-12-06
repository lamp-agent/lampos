BEGIN;

-- The scheduler cannot derive a tenant subject from its one-way digest.
ALTER TABLE users ADD COLUMN tenant_subject bytea
    CHECK (tenant_subject IS NULL OR sha256(tenant_subject)=tenant_id);
UPDATE users u SET tenant_subject = (
    SELECT r.tenant_subject FROM agent_runs r
    WHERE r.user_id=u.id AND sha256(r.tenant_subject)=u.tenant_id LIMIT 1
) WHERE EXISTS (SELECT FROM agent_runs r WHERE r.user_id=u.id AND sha256(r.tenant_subject)=u.tenant_id);

CREATE TABLE triggers (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id text NOT NULL, user_id text NOT NULL,
    actor_id text NOT NULL, actor_type text NOT NULL CHECK(actor_type IN ('HUMAN','AGENT','SYSTEM')),
    session_id uuid NOT NULL REFERENCES sessions(id), agent_id text NOT NULL REFERENCES agent_versions(agent_id),
    kind text NOT NULL CHECK(kind IN ('CRON','ONE_SHOT_TIMER','EVENT_STREAM')),
    instruction text NOT NULL CHECK(octet_length(instruction) BETWEEN 1 AND 8192),
    status text NOT NULL DEFAULT 'ACTIVE' CHECK(status IN ('ACTIVE','COMPLETED','CANCELED')),
    cron text NOT NULL DEFAULT '', timezone text NOT NULL DEFAULT '',
    misfire_policy text NOT NULL DEFAULT '', max_catchup_seconds integer NOT NULL DEFAULT 0,
    fire_at timestamptz, next_fire_at timestamptz,
    coalesce_window_ms integer NOT NULL DEFAULT 0, max_batch_size integer NOT NULL DEFAULT 0,
    hmac_secret_ref text NOT NULL DEFAULT '',
    operation_id text, creation_hash bytea NOT NULL CHECK(octet_length(creation_hash)=32),
    run_overrides jsonb NOT NULL DEFAULT '{}' CHECK(jsonb_typeof(run_overrides)='object'),
    revision bigint NOT NULL DEFAULT 1 CHECK(revision>0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(), updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(tenant_id,user_id,actor_id,actor_type,session_id,agent_id,operation_id),
    CHECK ((kind='ONE_SHOT_TIMER')=(fire_at IS NOT NULL)),
    CHECK ((kind='CRON')=(cron<>'' AND timezone<>'' AND misfire_policy IN ('FIRE_ONCE_NOW','SKIP_MISSED') AND max_catchup_seconds BETWEEN 1 AND 2678400)),
    CHECK ((kind='EVENT_STREAM')=(coalesce_window_ms BETWEEN 1 AND 86400000 AND max_batch_size BETWEEN 1 AND 32)),
    CHECK (hmac_secret_ref='' OR kind='EVENT_STREAM')
);
CREATE INDEX triggers_due ON triggers(next_fire_at,id) WHERE status='ACTIVE' AND next_fire_at IS NOT NULL;
CREATE INDEX triggers_owner_page ON triggers(tenant_id,user_id,actor_id,actor_type,id);

CREATE TABLE trigger_event_buffer (
    seq_no bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    trigger_id uuid NOT NULL REFERENCES triggers(id),
    external_event_id text COLLATE "C" NOT NULL,
    payload jsonb,
    payload_hash bytea NOT NULL CHECK(octet_length(payload_hash)=32),
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    consumed_at timestamptz,
    CHECK(consumed_at IS NOT NULL OR payload IS NOT NULL),
    UNIQUE(trigger_id,external_event_id)
);
CREATE INDEX trigger_buffer_pending ON trigger_event_buffer(trigger_id,seq_no) WHERE consumed_at IS NULL;
CREATE TABLE trigger_firings (
    trigger_id uuid NOT NULL REFERENCES triggers(id),
    slot_key text NOT NULL,
    run_id uuid NOT NULL UNIQUE REFERENCES agent_runs(id) DEFERRABLE INITIALLY DEFERRED,
    fired_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(trigger_id,slot_key)
);

ALTER TABLE agent_runs
 ADD COLUMN origin text NOT NULL DEFAULT 'USER_TURN' CHECK (origin IN ('USER_TURN','PROACTIVE_CRON','PROACTIVE_EVENT_BATCH','MEMORY_WEAVE')),
 ADD COLUMN run_kind text NOT NULL DEFAULT 'TURN' CHECK (run_kind IN ('TURN','MEMORY_WEAVE')),
 ADD CHECK ((origin='MEMORY_WEAVE')=(run_kind='MEMORY_WEAVE'));
ALTER TABLE sessions
 ADD COLUMN last_weaved_seq_no bigint NOT NULL DEFAULT 0 CHECK (last_weaved_seq_no BETWEEN 0 AND last_seq_no),
 ADD COLUMN last_activity_at timestamptz NOT NULL DEFAULT now(),
 ADD COLUMN weave_retry_at timestamptz;
CREATE FUNCTION lamp_mark_session_activity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 NEW.last_activity_at := clock_timestamp();
 RETURN NEW;
END $$;
CREATE TRIGGER update_session_activity BEFORE UPDATE OF last_seq_no ON sessions
 FOR EACH ROW WHEN (NEW.last_seq_no>OLD.last_seq_no) EXECUTE FUNCTION lamp_mark_session_activity();
CREATE INDEX sessions_idle_weave ON sessions(last_activity_at,id) WHERE status='ACTIVE' AND last_seq_no>last_weaved_seq_no;
CREATE INDEX runs_timer_due ON agent_runs(wake_at,id) WHERE status IN ('WAITING_TIMER','WAITING_REMOTE_JOB') AND wake_at IS NOT NULL;
DROP INDEX agent_runs_active_session;
DROP INDEX agent_runs_active_parent;
CREATE INDEX agent_runs_active_session ON agent_runs(session_id,enqueue_no)
 WHERE status NOT IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL');
CREATE INDEX agent_runs_active_parent ON agent_runs(parent_session_id,enqueue_no)
 WHERE mode='queued' AND status NOT IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL');
ALTER TABLE agent_runs DROP CONSTRAINT agent_runs_status_check, ADD CONSTRAINT agent_runs_status_check CHECK (status IN ('QUEUED','RUNNING','WAITING_TIMER','WAITING_REMOTE_JOB','WAITING_APPROVAL','WAITING_USER_INPUT','COMPLETED','FAILED','CANCELED','QUARANTINED_POISON_PILL','COMPLETED_SUPPRESSED'));
UPDATE agent_versions v SET tool_policy=jsonb_set(tool_policy,'{allowed_tools}',
 (SELECT jsonb_agg(DISTINCT n ORDER BY n) FROM jsonb_array_elements_text((v.tool_policy->'allowed_tools') || '["schedule_wakeup","list_wakeups","cancel_wakeup"]'::jsonb) f(n)))
 WHERE version=1 AND agent_id='dot-default' AND EXISTS(SELECT FROM agent_definitions d WHERE d.id=v.agent_id AND d.visibility='SYSTEM');

ALTER TABLE memories
    ADD COLUMN valid_from timestamptz,
    ADD COLUMN superseded_at timestamptz,
    ADD COLUMN superseded_by_id uuid REFERENCES memories(id),
    ADD COLUMN retraction_reason text,
    ADD COLUMN source_session_id uuid REFERENCES sessions(id),
    ADD COLUMN source_start_seq bigint,
    ADD COLUMN source_end_seq bigint,
    ADD COLUMN source_seq_range int8range GENERATED ALWAYS AS
        (CASE WHEN source_start_seq IS NOT NULL THEN int8range(source_start_seq,source_end_seq,'[]') END) STORED,
    ADD COLUMN normalized_search text NOT NULL DEFAULT '',
    ADD COLUMN search_tokens tsvector GENERATED ALWAYS AS
        (to_tsvector('simple'::regconfig,content || ' ' || normalized_search)) STORED,
    ADD CHECK ((source_session_id IS NULL AND source_start_seq IS NULL AND source_end_seq IS NULL)
            OR (source_session_id IS NOT NULL AND source_start_seq>0 AND source_end_seq>=source_start_seq)),
    ADD CHECK (superseded_by_id IS NULL OR (superseded_at IS NOT NULL AND superseded_by_id<>id));
UPDATE memories SET valid_from=created_at;
ALTER TABLE memories ALTER COLUMN valid_from SET NOT NULL, ALTER COLUMN valid_from SET DEFAULT now();
CREATE INDEX memories_search ON memories USING gin(search_tokens);
CREATE INDEX memories_active_scope ON memories(dot_id,agent_id,valid_from DESC,id) WHERE superseded_at IS NULL;

CREATE TABLE user_core_memory_blocks (
    user_id uuid NOT NULL REFERENCES users(id),
    agent_id text REFERENCES agent_definitions(id),
    content text NOT NULL CHECK(octet_length(content) BETWEEN 1 AND 400),
    token_count integer NOT NULL CHECK(token_count=octet_length(content)),
    version integer NOT NULL CHECK(version>0),
    UNIQUE NULLS NOT DISTINCT(user_id,agent_id)
);
CREATE TABLE episodic_digests (
    session_id uuid NOT NULL REFERENCES sessions(id),
    start_seq bigint NOT NULL CHECK(start_seq>0),
    end_seq bigint NOT NULL CHECK(end_seq>=start_seq),
    content text NOT NULL,
    start_at timestamptz NOT NULL, end_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    search_tokens tsvector GENERATED ALWAYS AS(to_tsvector('simple'::regconfig,content)) STORED,
    PRIMARY KEY(session_id,start_seq,end_seq)
);
CREATE INDEX episodic_digest_time ON episodic_digests(session_id,start_at,end_at);
CREATE INDEX episodic_digest_search ON episodic_digests USING gin(search_tokens);
CREATE TABLE memory_weave_plans (
    run_id uuid PRIMARY KEY REFERENCES agent_runs(id),
    plan jsonb NOT NULL CHECK(jsonb_typeof(plan)='object')
);

ALTER TABLE outbox_events DROP CONSTRAINT outbox_events_event_type_check, ADD CONSTRAINT outbox_events_event_type_check CHECK (event_type IN ('run.completed','run.failed','run.canceled','interaction.ask_user','interaction.hitl_required','proactive.message'));
CREATE OR REPLACE FUNCTION lamp_capture_run_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    target record;
    kind text;
    body jsonb;
    answer record;
    source_room record;
    trigger_message text := COALESCE(NEW.trigger_external_message_id,'');
BEGIN
    IF NEW.run_kind='MEMORY_WEAVE' THEN RETURN NULL; END IF;
    SELECT s.app_id,s.external_session_key,s.agent_id,s.dot_id,s.parent_session_id,s.spawned_from_event_id,a.webhook_url,COALESCE(src.bot_hop_count,0)+1 AS next_hop
      INTO target FROM sessions s JOIN tenant_apps a ON a.id=s.app_id
      LEFT JOIN session_events src ON src.session_id=s.id AND src.seq_no=NEW.origin_event_seq
      WHERE s.id=NEW.session_id AND a.status='ACTIVE' AND a.webhook_url<>'';
    IF NOT FOUND THEN RETURN NULL; END IF;
    body := jsonb_build_object('status',NEW.status,'bot_hop_count',target.next_hop);
    IF target.external_session_key IS NULL THEN
        -- Each delegation edge references its committed source event in the
        -- parent. Use that immutable chain even after the parent has advanced
        -- to another message; do not guess from its latest active run.
        WITH RECURSIVE ancestors(id,parent_session_id,origin,room,source) AS (
            SELECT p.id,p.parent_session_id,p.spawned_from_event_id,p.external_session_key,target.spawned_from_event_id
            FROM sessions p WHERE p.id=target.parent_session_id AND p.dot_id=target.dot_id AND p.app_id=target.app_id
            UNION ALL
            SELECT p.id,p.parent_session_id,p.spawned_from_event_id,p.external_session_key,a.origin
            FROM ancestors a JOIN sessions p ON p.id=a.parent_session_id AND p.dot_id=target.dot_id AND p.app_id=target.app_id
            WHERE a.room IS NULL
        )
        SELECT a.room,e.external_message_id,e.bot_hop_count+1 AS next_hop INTO source_room
        FROM ancestors a JOIN session_events e ON e.session_id=a.id AND e.id=a.source WHERE a.room IS NOT NULL;
        IF NOT FOUND THEN RAISE EXCEPTION 'missing delegated external session correlation'; END IF;
        target.external_session_key:=source_room.room;
        target.next_hop:=source_room.next_hop;
        trigger_message:=COALESCE(source_room.external_message_id,'');
        body:=body||jsonb_build_object('delegated',true,'parent_session_id',target.parent_session_id,'bot_hop_count',target.next_hop);
    END IF;
    CASE NEW.status
      WHEN 'COMPLETED' THEN
        kind := CASE WHEN NEW.origin IN ('PROACTIVE_CRON','PROACTIVE_EVENT_BATCH') THEN 'proactive.message' ELSE 'run.completed' END;
        SELECT e.id,e.text_content,e.external_message_id,e.bot_hop_count
          INTO answer FROM run_stream_events j JOIN session_events e
          ON e.session_id=j.session_id AND e.id=CASE WHEN pg_input_is_valid(j.data->>'event_id','uuid') THEN (j.data->>'event_id')::uuid END AND e.role='assistant'
          WHERE j.session_id=NEW.session_id AND j.run_id=NEW.id AND j.event_type='turn.completed'
          ORDER BY j.seq_no DESC LIMIT 1;
        IF FOUND THEN
          body := body || jsonb_strip_nulls(jsonb_build_object('event_id',answer.id,'text',answer.text_content,
              'external_message_id',answer.external_message_id,'bot_hop_count',GREATEST(target.next_hop,answer.bot_hop_count)));
        END IF;
      WHEN 'FAILED' THEN kind:='run.failed'; body:=body||jsonb_build_object('code',NEW.last_error);
      WHEN 'QUARANTINED_POISON_PILL' THEN kind:='run.failed'; body:=body||jsonb_build_object('code','poison_pill');
      WHEN 'CANCELED' THEN kind:='run.canceled';
      WHEN 'WAITING_USER_INPUT' THEN kind:='interaction.ask_user'; body:=body||COALESCE(NULLIF(NEW.checkpoint->'interaction','null'::jsonb),'{}'::jsonb);
      WHEN 'WAITING_APPROVAL' THEN kind:='interaction.hitl_required'; body:=body||COALESCE(NULLIF(NEW.checkpoint->'interaction','null'::jsonb),'{}'::jsonb);
    END CASE;
    INSERT INTO outbox_events(app_id,agent_id,session_id,external_session_key,trigger_external_message_id,run_id,event_type,payload,endpoint)
      VALUES(target.app_id,target.agent_id,NEW.session_id,target.external_session_key,trigger_message,NEW.id,kind,body,target.webhook_url);
    RETURN NULL;
END $$;

COMMIT;
