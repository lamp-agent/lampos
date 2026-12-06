BEGIN;

LOCK TABLE users, auth_spent_bootstrap, auth_refresh_grants IN EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM users)
       OR EXISTS (SELECT 1 FROM auth_spent_bootstrap)
       OR EXISTS (SELECT 1 FROM auth_refresh_grants) THEN
        RAISE EXCEPTION 'cannot discard owner history or credential records' USING ERRCODE = '55000';
    END IF;
END;
$$;

DROP TABLE auth_refresh_grants;
DROP TABLE auth_spent_bootstrap;

DROP TABLE run_stream_events;
DROP TABLE session_stream_heads;
DROP TABLE agent_runs;
ALTER TABLE dots DROP CONSTRAINT dots_user_identity;

DROP TABLE eval_case_results, eval_runs, artifacts, memories;
DROP TABLE session_events, sessions;
DROP TABLE dots, users;
DROP FUNCTION lamp_guard_session();
DROP FUNCTION lamp_reject_event_mutation();
-- The extension may also serve other applications in this database.

COMMIT;
