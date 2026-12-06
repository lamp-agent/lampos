BEGIN;

DROP TRIGGER run_a2a_push ON agent_runs;
DROP FUNCTION lamp_capture_a2a_push();
DROP FUNCTION lamp_enqueue_a2a_push(agent_runs);
DELETE FROM outbox_events WHERE a2a_push_id IS NOT NULL;
ALTER TABLE outbox_events DROP CONSTRAINT outbox_destination_kind, DROP COLUMN a2a_push_id, ALTER COLUMN app_id SET NOT NULL;
DROP TABLE a2a_push_configs;

DROP TABLE interop_tasks;

DROP INDEX run_task_events;

DROP TABLE interop_rate_limits;
ALTER TABLE tenant_apps DROP COLUMN interop_config;
ALTER TABLE agent_definitions DROP COLUMN interop_config;

COMMIT;
