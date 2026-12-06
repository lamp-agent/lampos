BEGIN;

DO $$ BEGIN
    LOCK TABLE agent_runs,swarm_budget_jobs,swarm_budget_intents IN ACCESS EXCLUSIVE MODE;
    IF EXISTS(SELECT 1 FROM swarm_budget_intents) THEN
        RAISE EXCEPTION 'outstanding swarm budget holds must be settled before downgrade' USING ERRCODE='55000';
    END IF;
    DROP TRIGGER swarm_budget_transition ON agent_runs;
    DROP FUNCTION lamp_queue_budget_settlement();
    DROP TABLE swarm_budget_jobs,swarm_budget_intents;
END $$;

DO $$ BEGIN
 LOCK TABLE swarm_groups,swarm_members,agent_runs IN ACCESS EXCLUSIVE MODE;
 IF EXISTS(SELECT FROM swarm_groups) THEN RAISE EXCEPTION 'cannot discard swarm execution history'; END IF;
 DROP TRIGGER swarm_child_transition ON agent_runs;
 DROP FUNCTION lamp_expire_swarms(integer),lamp_swarm_member_transition(),lamp_resolve_swarm(uuid),lamp_swarm_event(uuid,uuid,text,jsonb),lamp_swarm_snapshot(swarm_groups);
 UPDATE agent_versions v SET tool_policy=jsonb_set(tool_policy,'{allowed_tools}',(tool_policy->'allowed_tools')-'spawn_swarm')
 WHERE version=1 AND agent_id='dot-default' AND EXISTS(SELECT 1 FROM agent_definitions d WHERE d.id=v.agent_id AND d.visibility='SYSTEM');
 DROP TABLE swarm_members,swarm_groups;
 ALTER TABLE agent_runs DROP CONSTRAINT agent_runs_status_check,
 ADD CONSTRAINT agent_runs_status_check CHECK(status IN ('QUEUED','RUNNING','WAITING_TIMER','WAITING_REMOTE_JOB','WAITING_APPROVAL','WAITING_USER_INPUT','COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL'));
END $$;

DO $downgrade$
BEGIN
LOCK TABLE session_plans,session_plan_items IN ACCESS EXCLUSIVE MODE;
 IF EXISTS(SELECT FROM session_plans) THEN
   RAISE EXCEPTION 'cannot discard versioned plan history' USING ERRCODE='55000';
 END IF;
DROP TABLE session_plan_items;
DROP TABLE session_plans;
UPDATE agent_versions SET tool_policy=jsonb_set(tool_policy,'{allowed_tools}',(tool_policy->'allowed_tools') - 'plan_update' - 'plan_write') WHERE version=1 AND agent_id='dot-default';
END
$downgrade$;

COMMIT;
