BEGIN;

DROP VIEW eval_case_trials;
DROP INDEX eval_matrix_owner_started;
-- The older schema requires a duration. Phase 6 keeps availability and the
-- original observations in evidence and restores SQL NULL on re-upgrade.
UPDATE eval_case_results SET duration_us=0 WHERE duration_us IS NULL;
ALTER TABLE eval_case_results ALTER COLUMN duration_us SET NOT NULL;

DROP TRIGGER publish_call_turn ON session_events;
DROP FUNCTION lamp_publish_call_turn();
DROP TABLE call_stream_events;
-- Canonical transcripts retain their cursor for a later re-upgrade.

COMMIT;
