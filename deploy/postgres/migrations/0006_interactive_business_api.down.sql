BEGIN;

LOCK TABLE session_turn_queue, steer_inbox, external_message_receipts, session_events, agent_runs IN EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM session_turn_queue)
       OR EXISTS (SELECT 1 FROM steer_inbox)
       OR EXISTS (SELECT 1 FROM external_message_receipts)
       OR EXISTS (SELECT 1 FROM session_events WHERE subtype <> '' OR cached_prompt_tokens <> 0)
       OR EXISTS (SELECT 1 FROM agent_runs WHERE cached_prompt_tokens <> 0) THEN
        RAISE EXCEPTION 'cannot discard interaction, external message or token accounting records' USING ERRCODE = '55000';
    END IF;
END;
$$;

-- Phase 11 retains total input/output usage but cannot retain cache-hit detail.
DO $downgrade$
BEGIN
    ALTER TABLE agent_runs DROP COLUMN cached_prompt_tokens;
    ALTER TABLE session_events DROP COLUMN cached_prompt_tokens;
END
$downgrade$;

DO $downgrade$
BEGIN
    LOCK TABLE agent_versions IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM agent_versions WHERE remote_tools <> '[]'::jsonb) THEN
        RAISE EXCEPTION 'cannot remove published remote tool definitions'
            USING ERRCODE = '55000', HINT = 'Restore the pre-Phase-12 backup or initialize a fresh database.';
    END IF;
    ALTER TABLE agent_versions DROP COLUMN remote_tools;
END
$downgrade$;

DO $downgrade$
BEGIN
    LOCK TABLE agent_runs, outbox_events IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM outbox_events) THEN
        RAISE EXCEPTION 'cannot drop webhook delivery records'
            USING ERRCODE = '55000', HINT = 'Restore the pre-Phase-12 backup or initialize a fresh database.';
    END IF;
    DROP TRIGGER run_outbox ON agent_runs;
    DROP FUNCTION lamp_capture_run_outbox();
    DROP INDEX run_outbox_completion;
    DROP TABLE outbox_events;
END
$downgrade$;

DO $downgrade$
BEGIN
    LOCK TABLE sessions, session_events, agent_runs, external_message_receipts IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM sessions WHERE app_id IS NOT NULL)
        OR EXISTS (SELECT FROM session_events WHERE external_message_id IS NOT NULL OR participant IS NOT NULL OR bot_hop_count <> 0)
        OR EXISTS (SELECT FROM agent_runs WHERE origin_event_seq IS NOT NULL) THEN
        RAISE EXCEPTION 'cannot remove external session identity, message attribution or run provenance'
            USING ERRCODE = '55000', HINT = 'Restore the pre-Phase-12 backup or initialize a fresh database.';
    END IF;
    -- Each receipt has a foreign key to an attributed external message.
    DROP TABLE external_message_receipts;
    ALTER TABLE agent_runs DROP COLUMN origin_event_seq, DROP COLUMN trigger_external_message_id;
    ALTER TABLE session_events DROP COLUMN external_message_id, DROP COLUMN participant, DROP COLUMN bot_hop_count;
    ALTER TABLE sessions DROP COLUMN app_id, DROP COLUMN external_session_key, DROP COLUMN topology;
END
$downgrade$;

DO $downgrade$
BEGIN
    LOCK TABLE tenant_apps IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM tenant_apps) THEN
        RAISE EXCEPTION 'cannot drop registered tenant apps'
            USING ERRCODE = '55000', HINT = 'Restore the pre-Phase-12 backup or initialize a fresh database.';
    END IF;
    DROP TABLE tenant_apps;
END
$downgrade$;

DROP INDEX run_interaction_decisions;
DROP INDEX agent_runs_waiting_user_input;
DROP TABLE steer_inbox,session_turn_queue;
ALTER TABLE session_events DROP COLUMN subtype;
ALTER TABLE agent_runs DROP CONSTRAINT agent_runs_status_check,
 ADD CONSTRAINT agent_runs_status_check CHECK(status IN ('QUEUED','RUNNING','WAITING_TIMER','WAITING_REMOTE_JOB','WAITING_APPROVAL','COMPLETED','FAILED','CANCELED','QUARANTINED_POISON_PILL'));

COMMIT;
