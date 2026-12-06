BEGIN;
DROP TRIGGER bind_outbox_trace ON outbox_events;
DROP FUNCTION lamp_bind_outbox_trace();
ALTER TABLE outbox_events DROP COLUMN trace_parent, DROP COLUMN trace_state;
ALTER TABLE trigger_firings DROP COLUMN trace_parent, DROP COLUMN trace_state;
ALTER TABLE trigger_event_buffer DROP COLUMN trace_parent, DROP COLUMN trace_state;
ALTER TABLE triggers DROP COLUMN trace_parent, DROP COLUMN trace_state;
ALTER TABLE agent_runs
    DROP COLUMN trace_parent, DROP COLUMN trace_state,
    DROP COLUMN run_trace_parent, DROP COLUMN run_trace_state;
COMMIT;
