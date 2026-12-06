BEGIN;
SET LOCAL lock_timeout = '5s';

CREATE OR REPLACE FUNCTION lamp_protect_agent_blueprint() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (to_jsonb(OLD)-'lifecycle_state'-'rolled_back') IS DISTINCT FROM (to_jsonb(NEW)-'lifecycle_state'-'rolled_back') THEN
   RAISE EXCEPTION 'agent version content is immutable' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END;
$$;
ALTER TABLE sessions ALTER CONSTRAINT sessions_parent_session_id_spawned_from_event_id_fkey NOT DEFERRABLE;
ALTER TABLE sessions ALTER CONSTRAINT sessions_id_latest_summary_event_id_fkey NOT DEFERRABLE;
DROP TRIGGER erasure_primary_delete ON sessions;
DROP TRIGGER sessions_guard ON sessions;
CREATE TRIGGER sessions_guard BEFORE UPDATE OR DELETE ON sessions FOR EACH ROW EXECUTE FUNCTION lamp_guard_session();
DROP TRIGGER erasure_canvas_delete ON canvas_revisions;
DROP TRIGGER canvas_revisions_immutable ON canvas_revisions;
CREATE TRIGGER canvas_revisions_immutable BEFORE UPDATE OR DELETE OR TRUNCATE ON canvas_revisions FOR EACH STATEMENT EXECUTE FUNCTION lamp_reject_event_mutation();
DROP TRIGGER erasure_event_delete ON session_events;
DROP TRIGGER events_append_only ON session_events;
CREATE TRIGGER events_append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON session_events FOR EACH STATEMENT EXECUTE FUNCTION lamp_reject_event_mutation();
DROP FUNCTION lamp_guard_erasure_delete();
DROP FUNCTION lamp_erasing_owner();
DROP TRIGGER erasure_credential ON user_credentials;
DROP TRIGGER erasure_canvas ON canvas_documents;
DROP TRIGGER erasure_memory ON memories;
DROP TRIGGER erasure_timeline ON session_timeline_operations;
DROP TRIGGER erasure_mutation ON speculative_mutations;
DROP TRIGGER erasure_artifact ON artifacts;
DROP TRIGGER erasure_campaign ON evolution_campaigns;
DROP TRIGGER erasure_trigger ON triggers;
DROP TRIGGER erasure_event ON session_events;
DROP TRIGGER erasure_session ON sessions;
DROP TRIGGER erasure_run ON agent_runs;
DROP FUNCTION lamp_guard_erasing_owner();
DROP TRIGGER erasure_interop ON interop_tasks;
DROP TRIGGER erasure_refresh ON auth_refresh_grants;
DROP TRIGGER erasure_bootstrap ON users;
DROP FUNCTION lamp_guard_subject();
DROP FUNCTION lamp_check_erased_subject(bytea,text);
ALTER TABLE users DROP COLUMN erasing;

DROP TABLE erasure_jobs;
DROP TABLE erasure_storage_binding;
DROP FUNCTION lamp_reject_storage_rebinding();

ALTER TABLE computer_nodes DROP COLUMN data_region;

ALTER TABLE tenant_apps DROP COLUMN data_region;

ALTER TABLE users DROP COLUMN data_region;

DROP TABLE user_credentials;
ALTER TABLE tenant_apps DROP CONSTRAINT tenant_webhook_envelope;
ALTER TABLE a2a_push_configs DROP CONSTRAINT a2a_push_envelope,
    ADD CONSTRAINT a2a_push_configs_signing_key_check CHECK (octet_length(signing_key) BETWEEN 32 AND 256);

-- Change reloptions only. Existing pages adopt the fill factor during normal turnover.
ALTER TABLE agent_runs RESET (fillfactor, autovacuum_vacuum_scale_factor, autovacuum_analyze_scale_factor);
ALTER TABLE outbox_events RESET (fillfactor, autovacuum_vacuum_scale_factor, autovacuum_analyze_scale_factor);
ALTER TABLE trigger_firings RESET (fillfactor, autovacuum_vacuum_scale_factor, autovacuum_analyze_scale_factor);
ALTER TABLE swarm_groups RESET (fillfactor, autovacuum_vacuum_scale_factor, autovacuum_analyze_scale_factor);

COMMIT;
