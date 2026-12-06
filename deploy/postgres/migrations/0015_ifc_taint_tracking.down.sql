BEGIN;

DROP TRIGGER guard_run_taint ON agent_runs;
DROP FUNCTION lamp_guard_run_taint();
ALTER TABLE agent_runs DROP COLUMN taint_state;
ALTER TABLE agent_versions
    DROP COLUMN allowed_egress_domains,
    DROP COLUMN block_unaligned,
    DROP COLUMN ifc_policy;

COMMIT;
