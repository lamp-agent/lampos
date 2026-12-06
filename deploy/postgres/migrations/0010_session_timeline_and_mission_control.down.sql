BEGIN;

DROP TRIGGER mission_run_usage ON run_stream_events;
DROP FUNCTION lamp_mission_usage();
ALTER TABLE agent_runs DROP COLUMN observed_tokens,DROP COLUMN mission_last_usage;
DROP INDEX mission_checkpoint_run;
DROP INDEX mission_owner_runs;
DROP FUNCTION lamp_mission_bucket(text);

DO $downgrade$
BEGIN
    LOCK TABLE sessions,session_event_segments,workspace_checkpoints,session_timeline_operations IN ACCESS EXCLUSIVE MODE;
    IF EXISTS(SELECT FROM sessions WHERE lineage_revision<>0 OR forked_from_session_id IS NOT NULL)
       OR EXISTS(SELECT FROM workspace_checkpoints) OR EXISTS(SELECT FROM session_timeline_operations) THEN
        RAISE EXCEPTION 'timeline or workspace checkpoint data require this schema' USING ERRCODE='55000';
    END IF;
    DROP TRIGGER timeline_event_admission ON session_events;
    DROP TRIGGER timeline_archive ON sessions;
    DROP FUNCTION lamp_timeline_archive_guard();
    DROP TRIGGER timeline_run_admission ON agent_runs;
    DROP FUNCTION lamp_timeline_guard();
    DROP TABLE session_timeline_operations,workspace_checkpoints,session_event_segments;
    ALTER TABLE sessions DROP COLUMN forked_from_session_id,DROP COLUMN fork_point_seq_no,DROP COLUMN fork_checkpoint_no,DROP COLUMN fork_profile_kind,
        DROP COLUMN active_head_seq_no,DROP COLUMN lineage_revision,DROP COLUMN tail_start_seq_no;
END $downgrade$;

COMMIT;
