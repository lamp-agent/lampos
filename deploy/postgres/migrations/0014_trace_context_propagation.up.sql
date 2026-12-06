BEGIN;

-- Only W3C trace context crosses durable boundaries. Baggage, credentials
-- and user content never enter these columns. Empty values disable tracing.
ALTER TABLE agent_runs
    ADD COLUMN trace_parent varchar(55) NOT NULL DEFAULT '',
    ADD COLUMN trace_state varchar(512) NOT NULL DEFAULT '',
    ADD COLUMN run_trace_parent varchar(55) NOT NULL DEFAULT '',
    ADD COLUMN run_trace_state varchar(512) NOT NULL DEFAULT '';

ALTER TABLE triggers
    ADD COLUMN trace_parent varchar(55) NOT NULL DEFAULT '',
    ADD COLUMN trace_state varchar(512) NOT NULL DEFAULT '';
ALTER TABLE trigger_event_buffer
    ADD COLUMN trace_parent varchar(55) NOT NULL DEFAULT '',
    ADD COLUMN trace_state varchar(512) NOT NULL DEFAULT '';
ALTER TABLE trigger_firings
    ADD COLUMN trace_parent varchar(55) NOT NULL DEFAULT '',
    ADD COLUMN trace_state varchar(512) NOT NULL DEFAULT '';
ALTER TABLE outbox_events
    ADD COLUMN trace_parent varchar(55) NOT NULL DEFAULT '',
    ADD COLUMN trace_state varchar(512) NOT NULL DEFAULT '';

-- Freeze the exact producing invocation on this receipt, before another
-- worker can resume a parked run and replace its invocation span.
CREATE FUNCTION lamp_bind_outbox_trace() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    SELECT CASE WHEN r.run_trace_parent <> '' THEN r.run_trace_parent ELSE r.trace_parent END,
           CASE WHEN r.run_trace_parent <> '' THEN r.run_trace_state ELSE r.trace_state END
      INTO STRICT NEW.trace_parent, NEW.trace_state
      FROM agent_runs r WHERE r.id = NEW.run_id AND r.session_id = NEW.session_id;
    RETURN NEW;
END $$;
CREATE TRIGGER bind_outbox_trace BEFORE INSERT ON outbox_events
    FOR EACH ROW EXECUTE FUNCTION lamp_bind_outbox_trace();

COMMIT;
