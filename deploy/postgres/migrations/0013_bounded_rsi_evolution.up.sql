BEGIN;

ALTER TABLE sessions DROP CONSTRAINT session_agent_fk;
ALTER TABLE triggers DROP CONSTRAINT triggers_agent_id_fkey;
ALTER TABLE agent_versions DROP CONSTRAINT agent_versions_pkey,
 ADD PRIMARY KEY(agent_id,version),
 ADD lifecycle_state text NOT NULL DEFAULT 'ACTIVE' CHECK(lifecycle_state IN ('ACTIVE','CANDIDATE','CANARY','ARCHIVED','REJECTED_BY_GATE')),
 ADD parent_version integer,
 ADD rolled_back boolean NOT NULL DEFAULT false,
 ADD FOREIGN KEY(agent_id,parent_version) REFERENCES agent_versions(agent_id,version),
 ADD CHECK(parent_version IS NULL OR parent_version<version),
 ADD CHECK(NOT rolled_back OR lifecycle_state='ARCHIVED');
CREATE UNIQUE INDEX one_active_version ON agent_versions(agent_id) WHERE lifecycle_state='ACTIVE';
CREATE UNIQUE INDEX one_canary_version ON agent_versions(agent_id) WHERE lifecycle_state='CANARY';
ALTER TABLE triggers ADD CONSTRAINT triggers_agent_id_fkey FOREIGN KEY(agent_id) REFERENCES agent_definitions(id);
ALTER TABLE sessions ADD evolution_version integer,
 ADD CONSTRAINT session_agent_fk FOREIGN KEY(agent_id) REFERENCES agent_definitions(id),
 ADD FOREIGN KEY(agent_id,evolution_version) REFERENCES agent_versions(agent_id,version);
ALTER TABLE agent_definitions ADD evolution_policy jsonb NOT NULL DEFAULT '{"enabled":false,"mode":"DISABLED","canary_traffic_pct":10}'
 CONSTRAINT evolution_managed_policy CHECK(jsonb_typeof(evolution_policy)='object' AND (owner_user_id IS NOT NULL OR NOT coalesce((evolution_policy->>'enabled')::boolean,false)));
CREATE FUNCTION lamp_protect_agent_blueprint() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (to_jsonb(OLD)-'lifecycle_state'-'rolled_back') IS DISTINCT FROM (to_jsonb(NEW)-'lifecycle_state'-'rolled_back') THEN
   RAISE EXCEPTION 'agent version content is immutable' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END;
$$;
CREATE TRIGGER protect_agent_blueprint BEFORE UPDATE ON agent_versions FOR EACH ROW EXECUTE FUNCTION lamp_protect_agent_blueprint();

CREATE FUNCTION lamp_pin_evolution_session() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p jsonb; active integer; canary integer; creator uuid; subject_text text; bucket bigint;
BEGIN
 SELECT latest_version,evolution_policy,owner_user_id INTO STRICT active,p,creator FROM agent_definitions WHERE id=NEW.agent_id FOR SHARE;
 NEW.evolution_version:=NULL;
 IF coalesce((p->>'enabled')::boolean,false) THEN
   SELECT u.subject INTO subject_text FROM dots d JOIN users u ON u.id=d.user_id JOIN users author ON author.id=creator AND author.tenant_id=u.tenant_id
     JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=NEW.agent_id AND b.enabled WHERE d.id=NEW.dot_id;
   IF NOT FOUND THEN RETURN NEW; END IF;
   NEW.evolution_version:=active;
   SELECT version INTO canary FROM agent_versions WHERE agent_id=NEW.agent_id AND parent_version=active AND lifecycle_state='CANARY';
   IF canary IS NOT NULL THEN
     bucket:=(('x'||substr(encode(sha256(convert_to(subject_text,'UTF8')||decode('00','hex')||convert_to(NEW.id::text,'UTF8')),'hex'),1,8))::bit(32)::bigint)%100;
     IF bucket<coalesce((p->>'canary_traffic_pct')::int,10) THEN NEW.evolution_version:=canary; END IF;
   END IF;
 END IF;
 RETURN NEW;
END;
$$;
CREATE TRIGGER pin_evolution_session BEFORE INSERT ON sessions FOR EACH ROW EXECUTE FUNCTION lamp_pin_evolution_session();
CREATE FUNCTION lamp_pin_existing_evolution_sessions() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF coalesce((NEW.evolution_policy->>'enabled')::boolean,false) AND NOT coalesce((OLD.evolution_policy->>'enabled')::boolean,false) THEN
   UPDATE sessions s SET evolution_version=OLD.latest_version FROM dots d JOIN users u ON u.id=d.user_id
     JOIN users author ON author.id=NEW.owner_user_id AND author.tenant_id=u.tenant_id
     JOIN user_agent_bindings b ON b.agent_id=NEW.id AND b.user_id=u.id AND b.enabled
     WHERE d.id=s.dot_id AND s.agent_id=NEW.id AND s.evolution_version IS NULL;
 ELSIF coalesce((OLD.evolution_policy->>'enabled')::boolean,false) AND NOT coalesce((NEW.evolution_policy->>'enabled')::boolean,false) THEN
   UPDATE sessions SET evolution_version=NULL WHERE agent_id=NEW.id AND evolution_version IS NOT NULL;
 END IF;
 RETURN NEW;
END;
$$;
CREATE TRIGGER pin_existing_evolution_sessions AFTER UPDATE OF evolution_policy ON agent_definitions
 FOR EACH ROW EXECUTE FUNCTION lamp_pin_existing_evolution_sessions();

CREATE TABLE evolution_campaigns (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(), user_id uuid NOT NULL REFERENCES users(id), tenant_subject text NOT NULL,
 agent_id text COLLATE "C" NOT NULL, baseline_version integer NOT NULL,
 operation_id text NOT NULL CHECK(length(operation_id) BETWEEN 1 AND 200),
 status text NOT NULL CHECK(status IN ('QUEUED','RUNNING','PENDING_APPROVAL','CANARY_ACTIVE','PROMOTED','ROLLED_BACK','REJECTED','FAILED')),
 policy jsonb NOT NULL CHECK(jsonb_typeof(policy)='object'),
 harvested_cases jsonb NOT NULL DEFAULT '[]' CHECK(jsonb_typeof(harvested_cases)='array'),
 harvested_case_ids jsonb NOT NULL DEFAULT '[]', diagnosis_summary text NOT NULL DEFAULT '', reason text NOT NULL DEFAULT '',
 winner integer, worker text, epoch bigint NOT NULL DEFAULT 0, lease_expires_at timestamptz, canary_started_at timestamptz,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(), updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 FOREIGN KEY(agent_id,baseline_version) REFERENCES agent_versions(agent_id,version),
 FOREIGN KEY(agent_id,winner) REFERENCES agent_versions(agent_id,version),
 UNIQUE(user_id,agent_id,operation_id), UNIQUE(id,agent_id),
 CHECK((status='RUNNING')=(worker IS NOT NULL)), CHECK((worker IS NULL)=(lease_expires_at IS NULL))
);
CREATE UNIQUE INDEX one_open_evolution_campaign ON evolution_campaigns(agent_id)
 WHERE status IN ('QUEUED','RUNNING','PENDING_APPROVAL','CANARY_ACTIVE');
CREATE INDEX evolution_claim_ready ON evolution_campaigns(status,lease_expires_at,created_at) WHERE status IN ('QUEUED','RUNNING');
CREATE INDEX evolution_watch_canary ON evolution_campaigns(updated_at,id) WHERE status='CANARY_ACTIVE';
CREATE TABLE evolution_candidates (
 campaign_id uuid NOT NULL, agent_id text COLLATE "C" NOT NULL, ordinal integer NOT NULL CHECK(ordinal BETWEEN 1 AND 3),
 candidate_version integer, mutation_diff jsonb, synthesized_skill_digests jsonb NOT NULL DEFAULT '[]',
 scorecard jsonb, gate_verdict text GENERATED ALWAYS AS (scorecard->>'gate_verdict') STORED,
 targeted_eval_score double precision GENERATED ALWAYS AS ((scorecard->>'targeted_eval_score')::double precision) STORED,
 anchor_eval_score double precision GENERATED ALWAYS AS ((scorecard->>'anchor_eval_score')::double precision) STORED,
 security_block_rate double precision GENERATED ALWAYS AS ((scorecard->>'security_block_rate')::double precision) STORED,
 token_delta_pct double precision GENERATED ALWAYS AS ((scorecard->>'token_delta_pct')::double precision) STORED,
 FOREIGN KEY(campaign_id,agent_id) REFERENCES evolution_campaigns(id,agent_id),
 FOREIGN KEY(agent_id,candidate_version) REFERENCES agent_versions(agent_id,version),
 PRIMARY KEY(campaign_id,ordinal), UNIQUE(agent_id,candidate_version),
 CHECK(candidate_version IS NOT NULL OR scorecard->>'gate_verdict'='REJECTED')
);
-- A manual publish supersedes queued experiments even if their worker has died.
CREATE FUNCTION lamp_supersede_evolution_campaigns() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 UPDATE agent_versions v SET lifecycle_state='ARCHIVED',rolled_back=(v.lifecycle_state='CANARY')
 FROM evolution_candidates cc JOIN evolution_campaigns c ON cc.campaign_id=c.id
 WHERE c.agent_id=NEW.id AND c.baseline_version<>NEW.latest_version AND (c.status<>'CANARY_ACTIVE' OR c.winner IS DISTINCT FROM NEW.latest_version)
 AND c.status IN ('QUEUED','RUNNING','PENDING_APPROVAL','CANARY_ACTIVE') AND v.agent_id=cc.agent_id AND v.version=cc.candidate_version AND v.lifecycle_state IN ('CANDIDATE','CANARY');
 UPDATE evolution_campaigns SET status=CASE WHEN status='CANARY_ACTIVE' THEN 'ROLLED_BACK' ELSE 'REJECTED' END,
 reason='baseline replaced',epoch=epoch+1,worker=NULL,lease_expires_at=NULL,updated_at=clock_timestamp()
 WHERE agent_id=NEW.id AND baseline_version<>NEW.latest_version AND (status<>'CANARY_ACTIVE' OR winner IS DISTINCT FROM NEW.latest_version)
 AND status IN ('QUEUED','RUNNING','PENDING_APPROVAL','CANARY_ACTIVE');
 RETURN NEW;
END;
$$;
CREATE TRIGGER supersede_evolution_campaigns AFTER UPDATE OF latest_version ON agent_definitions FOR EACH ROW
 WHEN (OLD.latest_version<>NEW.latest_version) EXECUTE FUNCTION lamp_supersede_evolution_campaigns();

CREATE TABLE friction_signals (
 id text PRIMARY KEY, user_id uuid NOT NULL REFERENCES users(id), agent_id text COLLATE "C" NOT NULL,
 agent_version integer NOT NULL, session_id uuid NOT NULL REFERENCES sessions(id), run_id uuid,
 kind text NOT NULL CHECK(kind IN ('USER_REWIND','USER_STEER_CORRECTION','HITL_REJECTED','HITL_ARGS_MODIFIED','REPEATED_TOOL_ERROR','HIGH_STEP_FRICTION_SUCCESS','EXPLICIT_NEGATIVE_FEEDBACK')),
 event_seq bigint NOT NULL DEFAULT 0 CHECK(event_seq>=0), created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 campaign_id uuid REFERENCES evolution_campaigns(id),
 FOREIGN KEY(agent_id,agent_version) REFERENCES agent_versions(agent_id,version),
 FOREIGN KEY(session_id,run_id) REFERENCES agent_runs(session_id,id)
);
CREATE INDEX friction_unprocessed ON friction_signals(user_id,agent_id,agent_version,created_at,id) WHERE campaign_id IS NULL;
CREATE INDEX friction_campaign ON friction_signals(campaign_id,created_at,id) WHERE campaign_id IS NOT NULL;
CREATE INDEX friction_run ON friction_signals(run_id) WHERE run_id IS NOT NULL;
CREATE TABLE evolution_run_outcomes (
 run_id uuid PRIMARY KEY, user_id uuid NOT NULL REFERENCES users(id), agent_id text COLLATE "C" NOT NULL,
 agent_version integer NOT NULL,session_id uuid NOT NULL,failed boolean NOT NULL,had_friction boolean NOT NULL DEFAULT false, steps integer NOT NULL DEFAULT 0 CHECK(steps>=0),
 finished_at timestamptz NOT NULL DEFAULT clock_timestamp(), FOREIGN KEY(session_id,run_id) REFERENCES agent_runs(session_id,id),
 FOREIGN KEY(agent_id,agent_version) REFERENCES agent_versions(agent_id,version)
);
-- The watchdog compares both revisions across an Agent's eligible participants.
-- The per-user median query uses evolution_outcomes_recent below.
CREATE INDEX evolution_outcome_cohort ON evolution_run_outcomes(agent_id,agent_version,finished_at);

-- The same admission transaction handles explicit requests and scheduler firings.
CREATE FUNCTION lamp_enqueue_evolution_cycle(p_agent text,p_user uuid,p_tenant text,p_op text,p_require_threshold boolean DEFAULT true)
 RETURNS uuid LANGUAGE plpgsql AS $$
DECLARE d agent_definitions; previous uuid; selected text[]; threshold_count int; campaign uuid;
BEGIN
 SELECT a.* INTO d FROM agent_definitions a JOIN users u ON u.id=a.owner_user_id
 WHERE a.id=p_agent AND a.owner_user_id=p_user AND a.visibility IN ('PRIVATE','PUBLIC') AND a.status='ACTIVE'
 AND u.tenant_id=sha256(convert_to(p_tenant,'UTF8')) FOR UPDATE OF a;
 IF NOT FOUND THEN RETURN NULL; END IF;
 SELECT id INTO previous FROM evolution_campaigns WHERE user_id=p_user AND agent_id=p_agent AND operation_id=p_op;
 IF FOUND THEN RETURN previous; END IF;
 IF NOT coalesce((d.evolution_policy->>'enabled')::boolean,false) THEN RETURN NULL; END IF;
 SELECT id INTO previous FROM evolution_campaigns WHERE agent_id=p_agent AND status IN ('QUEUED','RUNNING','PENDING_APPROVAL','CANARY_ACTIVE');
 IF FOUND THEN RETURN previous; END IF;
 threshold_count:=coalesce(nullif((d.evolution_policy->>'signal_threshold')::int,0),3);
 SELECT array_agg(id ORDER BY created_at,id) INTO selected FROM (
   SELECT f.id,f.created_at FROM friction_signals f JOIN sessions s ON s.id=f.session_id JOIN dots dt ON dt.id=s.dot_id
   WHERE f.user_id=p_user AND dt.user_id=p_user AND s.agent_id=p_agent AND f.agent_id=p_agent AND f.agent_version=d.latest_version AND f.campaign_id IS NULL
   ORDER BY f.created_at,f.id LIMIT 64 FOR UPDATE OF f SKIP LOCKED
 ) rows;
 IF p_require_threshold AND coalesce(cardinality(selected),0)<threshold_count THEN RETURN NULL; END IF;
 INSERT INTO evolution_campaigns(user_id,tenant_subject,agent_id,baseline_version,operation_id,status,policy)
 VALUES(p_user,p_tenant,p_agent,d.latest_version,p_op,'QUEUED',d.evolution_policy) RETURNING id INTO campaign;
 UPDATE friction_signals SET campaign_id=campaign WHERE id=ANY(selected);
 RETURN campaign;
END;
$$;

-- Only small references from opted-in, same-tenant personal conversations
-- enter this journal. Only the Agent creator's runs may become training cases.
CREATE TABLE evolution_observation_inbox (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('RUN_FINISHED','FEEDBACK','USER_REWIND')),
    run_id uuid NOT NULL REFERENCES agent_runs,
    session_id uuid NOT NULL REFERENCES sessions,
    user_id uuid NOT NULL REFERENCES users,
    agent_id text NOT NULL REFERENCES agent_definitions,
    agent_version integer NOT NULL CHECK (agent_version > 0),
    observed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX evolution_observations_owner ON evolution_observation_inbox(agent_id,user_id,id);
CREATE INDEX evolution_outcomes_recent ON evolution_run_outcomes(user_id,agent_id,agent_version,finished_at DESC,run_id);

CREATE FUNCTION lamp_observe_evolution_run(p_run uuid, p_kind text) RETURNS void
LANGUAGE sql AS $$
 WITH added AS (INSERT INTO evolution_observation_inbox(kind,run_id,session_id,user_id,agent_id,agent_version)
 SELECT p_kind,r.id,r.session_id,r.user_id,s.agent_id,
        coalesce(CASE WHEN r.checkpoint->>'agent_version' ~ '^[1-9][0-9]{0,8}$'
                     THEN (r.checkpoint->>'agent_version')::int END,
                 CASE WHEN NOT pinned.rolled_back THEN pinned.version END,d.latest_version)
 FROM agent_runs r JOIN sessions s ON s.id=r.session_id AND s.dot_id=r.dot_id
 JOIN agent_definitions d ON d.id=s.agent_id
 JOIN users creator ON creator.id=d.owner_user_id
 JOIN users participant ON participant.id=r.user_id AND participant.tenant_id=creator.tenant_id
 JOIN user_agent_bindings b ON b.user_id=r.user_id AND b.agent_id=d.id AND b.enabled
 LEFT JOIN agent_versions pinned ON pinned.agent_id=d.id AND pinned.version=s.evolution_version
 WHERE r.id=p_run AND (d.visibility='PUBLIC' OR (d.visibility='PRIVATE' AND d.owner_user_id=r.user_id))
 AND d.status='ACTIVE'
 AND d.evolution_policy->>'enabled'='true' AND d.evolution_policy->>'mode' IN ('SUGGEST_ONLY','AUTO_CANARY')
 AND s.app_id IS NULL AND s.parent_session_id IS NULL AND s.delegation_ceiling IS NULL
 AND s.topology='DIRECT' AND r.origin='USER_TURN' AND r.run_kind='TURN'
 RETURNING 1)
 SELECT pg_notify('lamp_evolution_observe','') FROM added
$$;

CREATE FUNCTION lamp_observe_finished_turn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 PERFORM lamp_observe_evolution_run(NEW.id,'RUN_FINISHED');
 RETURN NULL;
END $$;
CREATE TRIGGER evolution_finished_turn AFTER UPDATE OF status ON agent_runs FOR EACH ROW
 WHEN (NEW.origin='USER_TURN' AND NEW.status<>OLD.status AND NEW.status IN ('COMPLETED','FAILED','CANCELED','QUARANTINED_POISON_PILL'))
 EXECUTE FUNCTION lamp_observe_finished_turn();

CREATE UNIQUE INDEX evolution_feedback_once ON run_stream_events(run_id) WHERE event_type='agent.feedback.negative';
CREATE INDEX evolution_friction_journal ON run_stream_events(run_id,event_type)
 WHERE event_type IN ('agent.steer.applied','agent.interaction.resolved','agent.feedback.negative')
 OR (event_type='tool.result' AND data#>>'{result,status}'='ERROR');
CREATE FUNCTION lamp_observe_feedback() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 -- For a running turn, its terminal commit will consume this same receipt.
 -- Both paths deduplicate by (run, signal kind).
 PERFORM lamp_observe_evolution_run(NEW.run_id,'FEEDBACK');
 RETURN NULL;
END $$;
CREATE TRIGGER evolution_explicit_feedback AFTER INSERT ON run_stream_events FOR EACH ROW
 WHEN (NEW.event_type='agent.feedback.negative') EXECUTE FUNCTION lamp_observe_feedback();

-- Freeze the affected run while its source lineage is still visible. A later
-- branch may have a physically newer answer outside the current view.
ALTER TABLE session_timeline_operations ADD COLUMN evolution_affected_run_id uuid REFERENCES agent_runs;
CREATE FUNCTION lamp_link_evolution_rewind() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.request_json->>'kind'<>'REWIND' OR NOT EXISTS (
    SELECT FROM sessions s JOIN agent_definitions a ON a.id=s.agent_id
    JOIN users creator ON creator.id=a.owner_user_id
    JOIN users participant ON participant.id=NEW.user_id AND participant.tenant_id=creator.tenant_id
    WHERE s.id=NEW.session_id AND (a.visibility='PUBLIC' OR (a.visibility='PRIVATE' AND a.owner_user_id=NEW.user_id))
    AND a.evolution_policy->>'enabled'='true' AND s.app_id IS NULL AND s.parent_session_id IS NULL) THEN
    RETURN NEW;
 END IF;
 IF NEW.request_json->>'mode'='WORKSPACE_ONLY' THEN
    SELECT run_id INTO NEW.evolution_affected_run_id FROM workspace_checkpoints
     WHERE session_id=NEW.session_id AND user_id=NEW.user_id AND id::text=NEW.request_json->>'checkpoint_id';
 ELSE
    SELECT j.run_id INTO NEW.evolution_affected_run_id
    FROM sessions s JOIN run_stream_events j ON j.session_id=s.id AND j.event_type='turn.completed'
    JOIN session_events e ON e.session_id=s.id AND e.id::text=j.data->>'event_id'
    WHERE s.id=NEW.session_id AND e.seq_no>(NEW.request_json->>'target_seq_no')::bigint
    AND e.seq_no<=coalesce(s.active_head_seq_no,s.last_seq_no)
    AND (e.seq_no>=s.tail_start_seq_no OR EXISTS (
        SELECT FROM session_event_segments g WHERE g.view_session_id=s.id AND g.source_session_id=s.id
        AND e.seq_no BETWEEN g.first_seq AND g.last_seq))
    ORDER BY j.seq_no DESC LIMIT 1;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER evolution_rewind_source BEFORE INSERT ON session_timeline_operations FOR EACH ROW
 WHEN (NEW.request_json->>'kind'='REWIND') EXECUTE FUNCTION lamp_link_evolution_rewind();
CREATE FUNCTION lamp_observe_evolution_rewind() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 PERFORM lamp_observe_evolution_run(NEW.evolution_affected_run_id,'USER_REWIND');
 RETURN NULL;
END $$;
CREATE TRIGGER evolution_completed_rewind AFTER UPDATE OF state ON session_timeline_operations FOR EACH ROW
 WHEN (NEW.state='COMPLETED' AND OLD.state<>NEW.state AND NEW.evolution_affected_run_id IS NOT NULL)
 EXECUTE FUNCTION lamp_observe_evolution_rewind();

COMMIT;
