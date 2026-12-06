BEGIN;

LOCK TABLE agent_runs, run_inner_calls IN EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM run_inner_calls)
       OR EXISTS (SELECT 1 FROM agent_runs WHERE crash_takeover_count > 0 OR status = 'QUARANTINED_POISON_PILL') THEN
        RAISE EXCEPTION 'cannot discard durable crash audit records' USING ERRCODE = '55000';
    END IF;
END;
$$;

-- Keep recovery intent for any nonterminal run already using a personal disk.
LOCK TABLE agent_runs IN EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM agent_runs WHERE personal_computer_used
        AND status NOT IN ('COMPLETED','FAILED','CANCELED','QUARANTINED_POISON_PILL')) THEN
        RAISE EXCEPTION 'complete or cancel runs with personal computer references before downgrade';
    END IF;
END;
$$;
ALTER TABLE agent_runs DROP COLUMN personal_computer_used;

-- A Phase 4 worker has no way to replay an in-flight micro-phase or completed
-- inner receipts. Preserve its evidence if an operator attempts a downgrade.
LOCK TABLE agent_runs IN EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM agent_runs r
        WHERE r.status NOT IN ('COMPLETED','FAILED','CANCELED','QUARANTINED_POISON_PILL')
          AND (r.checkpoint_phase<>'' OR EXISTS (SELECT 1 FROM run_inner_calls c WHERE c.run_id=r.id))
    ) THEN
        RAISE EXCEPTION 'complete or cancel runs with active crash-recovery checkpoints before downgrading';
    END IF;
END;
$$;
DROP INDEX agent_runs_waiting_approval;
DROP TABLE run_inner_calls;
DROP INDEX agent_runs_active_session;
DROP INDEX agent_runs_active_parent;
ALTER TABLE agent_runs
    DROP CONSTRAINT agent_runs_status_check,
    ADD CONSTRAINT agent_runs_status_check CHECK (status IN
        ('QUEUED','RUNNING','WAITING_REMOTE_JOB','WAITING_TIMER','WAITING_APPROVAL','COMPLETED','FAILED','CANCELED')),
    DROP COLUMN crash_takeover_count,
    DROP COLUMN checkpoint_phase;
CREATE INDEX agent_runs_active_session ON agent_runs (session_id,enqueue_no)
    WHERE status NOT IN ('COMPLETED','FAILED','CANCELED');
CREATE INDEX agent_runs_active_parent ON agent_runs (parent_session_id,enqueue_no)
    WHERE mode='queued' AND status NOT IN ('COMPLETED','FAILED','CANCELED');

COMMIT;
