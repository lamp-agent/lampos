BEGIN;

ALTER TABLE agent_runs DROP CONSTRAINT agent_runs_status_check,
 ADD CONSTRAINT agent_runs_status_check CHECK(status IN ('QUEUED','RUNNING','WAITING_TIMER','WAITING_REMOTE_JOB','WAITING_APPROVAL','WAITING_USER_INPUT','COMPLETED','FAILED','CANCELED','QUARANTINED_POISON_PILL'));
CREATE UNIQUE INDEX run_interaction_decisions ON run_stream_events(run_id,(data->>'interaction_id'))
 WHERE event_type='agent.interaction.resolved';
CREATE INDEX agent_runs_waiting_user_input ON agent_runs(session_id,enqueue_no) WHERE status='WAITING_USER_INPUT';
ALTER TABLE session_events ADD COLUMN subtype text NOT NULL DEFAULT ''
 CHECK(subtype='' OR (subtype='STEER' AND role='user'));
-- The run reservation contains immutable validated attachments, grants and overrides.
-- An edit changes only the queued text. This preserves the original request for idempotent retries.
CREATE TABLE session_turn_queue (
 id uuid PRIMARY KEY, session_id uuid NOT NULL, position integer NOT NULL CHECK(position>=1),
 content text NOT NULL, status text NOT NULL CHECK(status IN ('PENDING','DISPATCHED','DELETED','PROMOTED')),
 FOREIGN KEY(session_id,id) REFERENCES agent_runs(session_id,id)
);
CREATE INDEX session_turn_queue_head ON session_turn_queue(session_id,position,id) WHERE status='PENDING';
CREATE TABLE steer_inbox (
 id uuid PRIMARY KEY, session_id uuid NOT NULL, run_id uuid NOT NULL,
 arrival bigint GENERATED ALWAYS AS IDENTITY, content text NOT NULL, attachments jsonb NOT NULL DEFAULT '[]',
 status text NOT NULL DEFAULT 'PENDING' CHECK(status IN ('PENDING','APPLIED','EXPIRED')),
 applied_step integer, event_seq bigint,
 FOREIGN KEY(session_id,run_id) REFERENCES agent_runs(session_id,id),
 CHECK ((status='APPLIED')=(event_seq IS NOT NULL)), CHECK ((status='APPLIED')=(applied_step IS NOT NULL))
);
CREATE INDEX steer_inbox_pending ON steer_inbox(run_id,arrival) WHERE status='PENDING';
CREATE INDEX steer_inbox_applied ON steer_inbox(run_id,applied_step,event_seq) WHERE status='APPLIED';

CREATE TABLE tenant_apps (
 id text PRIMARY KEY CHECK(id ~ '^[a-z][a-z0-9-]{0,63}$'),
 name text NOT NULL CHECK(length(name) BETWEEN 1 AND 200),
 api_key_hash bytea UNIQUE NOT NULL CHECK(octet_length(api_key_hash)=32),
 webhook_url text NOT NULL DEFAULT '',
 webhook_signing_secret bytea NOT NULL DEFAULT ''::bytea,
 allowed_agent_ids jsonb NOT NULL CHECK(jsonb_typeof(allowed_agent_ids)='array'),
 daily_token_quota bigint NOT NULL DEFAULT 0 CHECK(daily_token_quota BETWEEN 0 AND 1099511627776),
 revision bigint NOT NULL DEFAULT 1 CHECK(revision>0),
 status text NOT NULL CHECK(status IN ('ACTIVE','DISABLED')),
 created_at timestamptz NOT NULL DEFAULT now(),
 updated_at timestamptz NOT NULL DEFAULT now(),
 CHECK(webhook_url='' OR octet_length(webhook_signing_secret)>=32)
);

ALTER TABLE sessions
 ADD COLUMN app_id text REFERENCES tenant_apps(id),
 ADD COLUMN external_session_key text COLLATE "C",
 ADD COLUMN topology text NOT NULL DEFAULT 'DIRECT' CHECK(topology IN ('DIRECT','GROUP')),
 ADD CHECK (external_session_key IS NULL OR app_id IS NOT NULL AND parent_session_id IS NULL),
 ADD CHECK (app_id IS NULL OR kind='TASK_SUBSESSION' AND (external_session_key IS NOT NULL OR parent_session_id IS NOT NULL)),
 ADD CHECK (external_session_key IS NOT NULL OR topology='DIRECT'),
 ADD UNIQUE(app_id,agent_id,external_session_key);
ALTER TABLE session_events
 ADD COLUMN external_message_id text COLLATE "C",
 ADD COLUMN participant jsonb CHECK(participant IS NULL OR jsonb_typeof(participant)='object'),
 ADD COLUMN bot_hop_count integer NOT NULL DEFAULT 0 CHECK(bot_hop_count BETWEEN 0 AND 65535),
 ADD UNIQUE(session_id,external_message_id);
ALTER TABLE agent_runs
 ADD COLUMN trigger_external_message_id text,
 ADD COLUMN origin_event_seq bigint,
 ADD CHECK ((trigger_external_message_id IS NULL)=(origin_event_seq IS NULL)),
 ADD FOREIGN KEY(session_id,origin_event_seq) REFERENCES session_events(session_id,seq_no),
 ADD UNIQUE(session_id,origin_event_seq);
-- A receipt preserves the original routing decision and digest even after
-- the associated run is canceled, edited, resumed, or completed.
CREATE TABLE external_message_receipts (
 session_id uuid NOT NULL,
 external_message_id text COLLATE "C" NOT NULL,
 request_hash bytea NOT NULL CHECK(octet_length(request_hash)=32),
 delivery_mode text NOT NULL CHECK(delivery_mode IN ('INGEST_ONLY','TRIGGER_RUN')),
 run_id uuid,
 PRIMARY KEY(session_id,external_message_id),
 FOREIGN KEY(session_id,external_message_id) REFERENCES session_events(session_id,external_message_id),
 FOREIGN KEY(session_id,run_id) REFERENCES agent_runs(session_id,id),
 CHECK((run_id IS NULL)=(delivery_mode='INGEST_ONLY'))
);

CREATE TABLE outbox_events (
    event_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    app_id text NOT NULL REFERENCES tenant_apps(id),
    agent_id text NOT NULL,
    session_id uuid NOT NULL,
    external_session_key text NOT NULL,
    trigger_external_message_id text NOT NULL,
    run_id uuid NOT NULL,
    event_type text NOT NULL CHECK (event_type IN ('run.completed','run.failed','run.canceled','interaction.ask_user','interaction.hitl_required')),
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    endpoint text NOT NULL,
    state text NOT NULL DEFAULT 'PENDING' CHECK (state IN ('PENDING','IN_FLIGHT','DELIVERED','DEAD_LETTER')),
    attempts integer NOT NULL DEFAULT 0 CHECK(attempts>=0),
    -- NULL makes an ordinary first delivery eligible as soon as its transaction commits.
    available_at timestamptz CHECK (available_at IS NOT NULL OR (state='PENDING' AND attempts=0)),
    last_error text NOT NULL DEFAULT '',
    FOREIGN KEY(session_id,run_id) REFERENCES agent_runs(session_id,id)
);
CREATE INDEX outbox_due ON outbox_events(coalesce(available_at,created_at),event_id) WHERE state IN ('PENDING','IN_FLIGHT');
CREATE INDEX run_outbox_completion ON run_stream_events(run_id,seq_no DESC) WHERE event_type='turn.completed';

-- All writers, including the cancel API and the crash reaper, cross this
-- transition inside the transaction that owns the run and canonical events.
CREATE FUNCTION lamp_capture_run_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    target record;
    kind text;
    body jsonb;
    answer record;
    source_room record;
    trigger_message text := COALESCE(NEW.trigger_external_message_id,'');
BEGIN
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
        kind := 'run.completed';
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
CREATE TRIGGER run_outbox AFTER UPDATE OF status ON agent_runs FOR EACH ROW
WHEN (OLD.status IS DISTINCT FROM NEW.status AND NEW.status IN ('COMPLETED','FAILED','CANCELED','QUARANTINED_POISON_PILL','WAITING_USER_INPUT','WAITING_APPROVAL'))
EXECUTE FUNCTION lamp_capture_run_outbox();

ALTER TABLE agent_versions ADD COLUMN remote_tools jsonb NOT NULL DEFAULT '[]'
  CHECK (jsonb_typeof(remote_tools) = 'array');

ALTER TABLE session_events ADD COLUMN cached_prompt_tokens bigint NOT NULL DEFAULT 0
  CHECK (cached_prompt_tokens BETWEEN 0 AND input_tokens);
ALTER TABLE agent_runs ADD COLUMN cached_prompt_tokens bigint NOT NULL DEFAULT 0
  CHECK (cached_prompt_tokens >= 0);

COMMIT;
