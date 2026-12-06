BEGIN;

-- A missing action, including the final one, may leave no sequence gap in
-- the guest journal. Never train on a partial episode after worker takeover.
ALTER TABLE agent_runs ADD COLUMN browser_trace_incomplete boolean NOT NULL DEFAULT false;

-- Private, creator-authorized evidence. Never project raw selectors or recovery
-- details into the session journal, BFF, outbox or telemetry.
CREATE TABLE browser_workflow_receipts (
    run_id uuid NOT NULL, session_id uuid NOT NULL,
    user_id uuid NOT NULL REFERENCES users(id), agent_id text COLLATE "C" NOT NULL,
    agent_version integer NOT NULL, checkpoint_step integer NOT NULL CHECK (checkpoint_step > 0),
    receipt_index integer NOT NULL CHECK (receipt_index > 0),
    operation_id text NOT NULL CHECK (octet_length(operation_id) BETWEEN 1 AND 512),
    skill_digest text NOT NULL CHECK (skill_digest ~ '^sha256:[a-f0-9]{64}$'),
    outcome text NOT NULL CHECK (outcome IN ('fast_success','dom_drift_fallback')),
    failed_step integer,
    receipt jsonb NOT NULL CHECK (jsonb_typeof(receipt)='object'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id,operation_id), UNIQUE (run_id,checkpoint_step,receipt_index),
    FOREIGN KEY (session_id,run_id) REFERENCES agent_runs(session_id,id),
    FOREIGN KEY (agent_id,agent_version) REFERENCES agent_versions(agent_id,version),
    CHECK ((outcome='dom_drift_fallback' AND failed_step IS NOT NULL AND failed_step > 0)
           OR (outcome='fast_success' AND failed_step IS NULL))
);
CREATE INDEX browser_workflow_owner_totals ON browser_workflow_receipts(user_id,agent_id,skill_digest) INCLUDE(outcome);

CREATE TABLE browser_action_traces (
    run_id uuid NOT NULL, session_id uuid NOT NULL,
    user_id uuid NOT NULL REFERENCES users(id), agent_id text COLLATE "C" NOT NULL,
    agent_version integer NOT NULL, checkpoint_step integer NOT NULL CHECK (checkpoint_step > 0),
    action_index integer NOT NULL CHECK (action_index > 0),
    trace_id text NOT NULL CHECK (trace_id ~ '^[a-f0-9]{64}$'),
    target_domain text NOT NULL CHECK (octet_length(target_domain) BETWEEN 1 AND 253),
    workflow_operation_id text,
    action jsonb NOT NULL CHECK (jsonb_typeof(action)='object'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id,trace_id), UNIQUE(run_id,checkpoint_step,action_index),
    FOREIGN KEY (session_id,run_id) REFERENCES agent_runs(session_id,id),
    FOREIGN KEY (agent_id,agent_version) REFERENCES agent_versions(agent_id,version),
    FOREIGN KEY (run_id,workflow_operation_id) REFERENCES browser_workflow_receipts(run_id,operation_id)
);
CREATE INDEX browser_action_owner_domain ON browser_action_traces(user_id,agent_id,agent_version,target_domain,run_id);

-- A candidate's private replay manifest is staged beside its scored revision.
CREATE TABLE evolution_browser_workflows (
    campaign_id uuid NOT NULL, ordinal integer NOT NULL,
    workflow jsonb NOT NULL CHECK (jsonb_typeof(workflow)='object'),
    PRIMARY KEY(campaign_id,ordinal),
    FOREIGN KEY(campaign_id,ordinal) REFERENCES evolution_candidates(campaign_id,ordinal) ON DELETE CASCADE
);

ALTER TABLE friction_signals
    DROP CONSTRAINT friction_signals_kind_check,
    ADD CONSTRAINT friction_signals_kind_check CHECK(kind IN (
        'USER_REWIND','USER_STEER_CORRECTION','HITL_REJECTED','HITL_ARGS_MODIFIED','REPEATED_TOOL_ERROR',
        'HIGH_STEP_FRICTION_SUCCESS','EXPLICIT_NEGATIVE_FEEDBACK','CRYSTALLIZED_SKILL_DRIFT','BROWSER_WORKFLOW_READY')),
    ADD COLUMN broken_skill_digest text,
    ADD COLUMN failed_step integer,
    ADD COLUMN recovery_run_id uuid,
    ADD CONSTRAINT browser_drift_signal_scope CHECK (
        (kind='CRYSTALLIZED_SKILL_DRIFT' AND broken_skill_digest IS NOT NULL
         AND broken_skill_digest ~ '^sha256:[a-f0-9]{64}$' AND failed_step IS NOT NULL AND failed_step > 0
         AND run_id IS NOT NULL AND recovery_run_id IS NOT NULL AND recovery_run_id=run_id)
        OR (kind<>'CRYSTALLIZED_SKILL_DRIFT' AND broken_skill_digest IS NULL
            AND failed_step IS NULL AND recovery_run_id IS NULL));
CREATE UNIQUE INDEX browser_drift_recovery_once ON friction_signals(agent_id,broken_skill_digest,failed_step,recovery_run_id)
    WHERE kind='CRYSTALLIZED_SKILL_DRIFT';

-- Manual and automatic campaign admission must both respect a creator
-- withdrawing skill consent after observation but before signal selection.
CREATE OR REPLACE FUNCTION lamp_enqueue_evolution_cycle(p_agent text,p_user uuid,p_tenant text,p_op text,p_require_threshold boolean DEFAULT true)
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
   AND (f.kind NOT IN ('BROWSER_WORKFLOW_READY','CRYSTALLIZED_SKILL_DRIFT')
        OR d.evolution_policy->'allowed_targets' ? 'SKILL_CRYSTALLIZATION')
   ORDER BY f.created_at,f.id LIMIT 64 FOR UPDATE OF f SKIP LOCKED
 ) rows;
 IF p_require_threshold AND coalesce(cardinality(selected),0)<threshold_count THEN RETURN NULL; END IF;
 INSERT INTO evolution_campaigns(user_id,tenant_subject,agent_id,baseline_version,operation_id,status,policy)
 VALUES(p_user,p_tenant,p_agent,d.latest_version,p_op,'QUEUED',d.evolution_policy) RETURNING id INTO campaign;
 UPDATE friction_signals SET campaign_id=campaign WHERE id=ANY(selected);
 RETURN campaign;
END;
$$;

COMMIT;
