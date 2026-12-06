BEGIN;

CREATE TABLE session_plans (
 session_id uuid NOT NULL, run_id uuid NOT NULL, revision integer NOT NULL CHECK (revision > 0),
 goal text NOT NULL CHECK (octet_length(goal) BETWEEN 1 AND 1024),
 PRIMARY KEY (session_id,run_id,revision),
 FOREIGN KEY (session_id,run_id) REFERENCES agent_runs(session_id,id)
);
CREATE TABLE session_plan_items (
 session_id uuid NOT NULL, run_id uuid NOT NULL, revision integer NOT NULL,
 item_id varchar(64) NOT NULL, position integer NOT NULL CHECK (position BETWEEN 1 AND 32),
 title text NOT NULL CHECK (octet_length(title) BETWEEN 1 AND 256),
 status text NOT NULL CHECK (status IN ('pending','in_progress','completed','blocked','skipped')),
 required boolean NOT NULL, assigned_agent_id varchar(64), acceptance_criteria text NOT NULL, outcome_note text NOT NULL,
 PRIMARY KEY(session_id,run_id,revision,item_id), UNIQUE(session_id,run_id,revision,position),
 FOREIGN KEY(session_id,run_id,revision) REFERENCES session_plans(session_id,run_id,revision)
);
UPDATE agent_versions v SET tool_policy=jsonb_set(tool_policy,'{allowed_tools}',
 (SELECT jsonb_agg(DISTINCT n ORDER BY n) FROM jsonb_array_elements_text((v.tool_policy->'allowed_tools') || '["plan_update","plan_write"]'::jsonb) f(n)))
WHERE version=1 AND agent_id='dot-default' AND EXISTS(SELECT 1 FROM agent_definitions d WHERE d.id=v.agent_id AND d.visibility='SYSTEM');

ALTER TABLE agent_runs DROP CONSTRAINT agent_runs_status_check,
 ADD CONSTRAINT agent_runs_status_check CHECK(status IN ('QUEUED','RUNNING','WAITING_TIMER','WAITING_REMOTE_JOB','WAITING_APPROVAL','WAITING_USER_INPUT','WAITING_SUBAGENTS','COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL'));

CREATE TABLE swarm_groups (
 id uuid PRIMARY KEY, parent_run_id uuid NOT NULL, parent_session_id uuid NOT NULL,
 parent_step_no integer NOT NULL, parent_tool_call_id text NOT NULL,
 join_policy text NOT NULL CHECK(join_policy IN ('ALL','QUORUM')),
 quorum_count integer NOT NULL CHECK(quorum_count BETWEEN 1 AND 64),
 timeout_at timestamptz NOT NULL,
 status text NOT NULL CHECK(status IN ('RUNNING','JOINING','COMPLETED','TIMED_OUT')),
 FOREIGN KEY(parent_session_id,parent_run_id) REFERENCES agent_runs(session_id,id),
 UNIQUE(parent_run_id,parent_step_no,parent_tool_call_id)
);
CREATE UNIQUE INDEX swarm_one_open_per_run ON swarm_groups(parent_run_id) WHERE status='RUNNING';
CREATE INDEX swarm_timeouts ON swarm_groups(timeout_at,id) WHERE status='RUNNING';
CREATE TABLE swarm_members (
 swarm_group_id uuid NOT NULL REFERENCES swarm_groups(id), position smallint NOT NULL,
 task_key text NOT NULL, child_run_id uuid NOT NULL UNIQUE, child_session_id uuid NOT NULL,
 target_agent_id text NOT NULL, max_token_budget bigint NOT NULL CHECK(max_token_budget>0),
 status text NOT NULL DEFAULT 'QUEUED', summary_text text NOT NULL DEFAULT '', detail_artifact_uri text NOT NULL DEFAULT '',
 PRIMARY KEY(swarm_group_id,position), UNIQUE(swarm_group_id,task_key),
 CHECK(octet_length(summary_text)<=4096 AND octet_length(detail_artifact_uri)<=2048),
 FOREIGN KEY(child_session_id,child_run_id) REFERENCES agent_runs(session_id,id)
);

CREATE FUNCTION lamp_swarm_snapshot(g swarm_groups) RETURNS jsonb LANGUAGE sql STABLE AS $$
 SELECT jsonb_build_object('swarm_group_id',g.id,'parent_tool_call_id',g.parent_tool_call_id,
  'status',g.status,'join_policy',g.join_policy,'quorum_count',g.quorum_count,'timeout_at',g.timeout_at,
  'members',coalesce(jsonb_agg(jsonb_build_object('task_key',m.task_key,'target_agent_id',m.target_agent_id,
   'child_session_id',m.child_session_id,'child_run_id',m.child_run_id,'max_token_budget',m.max_token_budget,
   'status',m.status,'summary_text',m.summary_text,'detail_artifact_uri',m.detail_artifact_uri) ORDER BY position),'[]'::jsonb))
 FROM swarm_members m WHERE m.swarm_group_id=g.id
$$;

CREATE FUNCTION lamp_swarm_event(sid uuid,rid uuid,kind text,payload jsonb) RETURNS void LANGUAGE sql AS $$
 WITH n AS (INSERT INTO session_stream_heads(session_id,last_seq) VALUES(sid,1)
 ON CONFLICT(session_id) DO UPDATE SET last_seq=session_stream_heads.last_seq+1 RETURNING last_seq)
 INSERT INTO run_stream_events(session_id,seq_no,run_id,event_type,data) SELECT sid,n.last_seq,rid,kind,payload FROM n
$$;

CREATE FUNCTION lamp_resolve_swarm(gid uuid) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE g swarm_groups; total int; done int; succeeded int; result jsonb; did_wake boolean:=false;
BEGIN
 SELECT * INTO g FROM swarm_groups WHERE id=gid FOR UPDATE;
 IF NOT FOUND OR g.status<>'RUNNING' THEN RETURN false; END IF;
 SELECT count(*),count(*) FILTER(WHERE status IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL')),
 count(*) FILTER(WHERE status IN ('COMPLETED','COMPLETED_SUPPRESSED'))
 INTO total,done,succeeded FROM swarm_members WHERE swarm_group_id=gid;
 IF clock_timestamp()>=g.timeout_at THEN g.status:='TIMED_OUT';
 ELSIF done=total OR (g.join_policy='QUORUM' AND succeeded>=g.quorum_count) THEN g.status:='COMPLETED';
 END IF;
 result:=lamp_swarm_snapshot(g);
 IF g.status<>'RUNNING' THEN
  UPDATE swarm_groups SET status='JOINING' WHERE id=gid;
  UPDATE agent_runs SET status='QUEUED',checkpoint=jsonb_set(checkpoint,'{swarm_result}',result),updated_at=clock_timestamp()
   WHERE id=g.parent_run_id AND status='WAITING_SUBAGENTS' AND checkpoint_step=g.parent_step_no+1;
  did_wake:=FOUND;
  UPDATE swarm_groups SET status=g.status WHERE id=gid;
 END IF;
 PERFORM lamp_swarm_event(g.parent_session_id,g.parent_run_id,'swarm.updated',result);
 IF did_wake THEN PERFORM lamp_swarm_event(g.parent_session_id,g.parent_run_id,'run.status',jsonb_build_object('status','QUEUED','checkpoint_step',g.parent_step_no+1)); END IF;
 RETURN did_wake;
END $$;

CREATE FUNCTION lamp_swarm_member_transition() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE gid uuid;
BEGIN
 SELECT g.id INTO gid FROM swarm_members m JOIN swarm_groups g ON g.id=m.swarm_group_id WHERE m.child_run_id=NEW.id FOR UPDATE OF g;
 IF FOUND THEN
  UPDATE swarm_members SET status=NEW.status WHERE child_run_id=NEW.id;
  PERFORM lamp_resolve_swarm(gid);
 END IF;
 RETURN NULL;
END $$;
CREATE TRIGGER swarm_child_transition AFTER UPDATE OF status ON agent_runs FOR EACH ROW
 WHEN (OLD.status IS DISTINCT FROM NEW.status)
 EXECUTE FUNCTION lamp_swarm_member_transition();

CREATE FUNCTION lamp_expire_swarms(batch_limit integer) RETURNS integer LANGUAGE plpgsql AS $$
DECLARE g record; wakes int:=0;
BEGIN
 FOR g IN SELECT id FROM swarm_groups WHERE status='RUNNING' AND timeout_at<=clock_timestamp() ORDER BY timeout_at,id
 LIMIT greatest(0,least(batch_limit,256)) FOR UPDATE SKIP LOCKED
 LOOP IF lamp_resolve_swarm(g.id) THEN wakes:=wakes+1; END IF; END LOOP;
 RETURN wakes;
END $$;

UPDATE agent_versions v SET tool_policy=jsonb_set(tool_policy,'{allowed_tools}',
 (SELECT jsonb_agg(DISTINCT n ORDER BY n) FROM jsonb_array_elements_text((v.tool_policy->'allowed_tools') || '["spawn_swarm"]'::jsonb) f(n)))
WHERE version=1 AND agent_id='dot-default' AND EXISTS(SELECT 1 FROM agent_definitions d WHERE d.id=v.agent_id AND d.visibility='SYSTEM');

CREATE TABLE swarm_budget_intents (
    group_id uuid PRIMARY KEY,
    parent_id uuid NOT NULL REFERENCES agent_runs(id),
    checkpoint_step integer NOT NULL,
    payload jsonb NOT NULL CHECK(jsonb_typeof(payload)='object')
);
CREATE INDEX swarm_budget_parent ON swarm_budget_intents(parent_id,checkpoint_step);
CREATE TABLE swarm_budget_jobs (
    group_id uuid NOT NULL REFERENCES swarm_budget_intents(group_id) ON DELETE CASCADE,
    child_id uuid REFERENCES agent_runs(id),
    queued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    -- A fresh settlement is immediately claimable even if the database clock moves back.
    retry_at timestamptz,
    UNIQUE NULLS NOT DISTINCT(group_id,child_id)
);
CREATE INDEX swarm_budget_ready ON swarm_budget_jobs(coalesce(retry_at,queued_at),group_id,child_id);

-- The job is visible at the same commit as its cause, even for administrative
-- cancellation, lease quarantine, or late completion after an early quorum.
CREATE FUNCTION lamp_queue_budget_settlement() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE finished boolean:=NEW.status IN ('COMPLETED','COMPLETED_SUPPRESSED','CANCELED','FAILED','QUARANTINED_POISON_PILL');
BEGIN
    IF finished AND OLD.status<>NEW.status THEN
        INSERT INTO swarm_budget_jobs(group_id,child_id)
        SELECT i.group_id,NEW.id FROM swarm_members m JOIN swarm_budget_intents i ON i.group_id=m.swarm_group_id
        WHERE m.child_run_id=NEW.id ON CONFLICT DO NOTHING;
    END IF;
    IF finished OR NEW.checkpoint_step<>OLD.checkpoint_step THEN
        INSERT INTO swarm_budget_jobs(group_id,child_id)
        SELECT i.group_id,NULL FROM swarm_budget_intents i
        WHERE i.parent_id=NEW.id AND (finished OR i.checkpoint_step<NEW.checkpoint_step)
          AND NOT EXISTS(SELECT FROM swarm_groups g WHERE g.id=i.group_id)
        ON CONFLICT DO NOTHING;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER swarm_budget_transition AFTER UPDATE OF status,checkpoint_step ON agent_runs
FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status OR OLD.checkpoint_step IS DISTINCT FROM NEW.checkpoint_step)
EXECUTE FUNCTION lamp_queue_budget_settlement();

COMMIT;
