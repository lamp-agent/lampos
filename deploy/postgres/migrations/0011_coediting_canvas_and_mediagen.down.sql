BEGIN;

LOCK TABLE canvas_documents,canvas_revisions,pending_media_jobs,steer_inbox,artifacts,media_generation_receipts IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
 IF EXISTS(SELECT FROM media_generation_receipts) OR EXISTS(SELECT FROM canvas_documents) OR EXISTS(SELECT FROM pending_media_jobs) OR EXISTS(SELECT FROM steer_inbox WHERE canvas_selection IS NOT NULL)
 OR EXISTS(SELECT FROM artifacts WHERE width<>0 OR height<>0 OR duration_ms<>0) THEN RAISE EXCEPTION 'cannot remove canvas history, media jobs, media metadata or canvas selections' USING ERRCODE='55000'; END IF;
END $$;
DROP TRIGGER cancel_media_jobs ON agent_runs;
DROP FUNCTION lamp_cancel_media_jobs();
DROP TABLE pending_media_jobs,canvas_revisions,canvas_documents;
ALTER TABLE run_stream_events DROP CONSTRAINT canvas_owner_stream_event, ALTER COLUMN run_id SET NOT NULL;
DROP TABLE media_generation_receipts;
ALTER TABLE artifacts DROP CONSTRAINT media_artifact_session;
ALTER TABLE steer_inbox DROP COLUMN canvas_selection;
ALTER TABLE artifacts DROP COLUMN width,DROP COLUMN height,DROP COLUMN duration_ms;
UPDATE agent_versions SET tool_policy=jsonb_set(tool_policy,'{allowed_tools}',(tool_policy->'allowed_tools')-'canvas_create'-'canvas_patch'-'canvas_read'-'generate_media') WHERE agent_id='dot-default' AND version=1;

COMMIT;
