BEGIN;

ALTER TABLE agent_runs DROP COLUMN browser_trace_incomplete;

DELETE FROM friction_signals WHERE kind IN ('CRYSTALLIZED_SKILL_DRIFT','BROWSER_WORKFLOW_READY');
DROP INDEX browser_drift_recovery_once;
ALTER TABLE friction_signals
    DROP CONSTRAINT browser_drift_signal_scope,
    DROP COLUMN recovery_run_id, DROP COLUMN failed_step, DROP COLUMN broken_skill_digest,
    DROP CONSTRAINT friction_signals_kind_check,
    ADD CONSTRAINT friction_signals_kind_check CHECK(kind IN (
        'USER_REWIND','USER_STEER_CORRECTION','HITL_REJECTED','HITL_ARGS_MODIFIED','REPEATED_TOOL_ERROR',
        'HIGH_STEP_FRICTION_SUCCESS','EXPLICIT_NEGATIVE_FEEDBACK'));
DROP TABLE evolution_browser_workflows,browser_action_traces,browser_workflow_receipts;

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
