BEGIN;
SET LOCAL lock_timeout = '5s';
LOCK TABLE agent_eval_jobs IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=38) THEN
        RAISE EXCEPTION 'migration 0038 rollback requires schema version 38';
    END IF;
    IF EXISTS (SELECT FROM agent_eval_jobs WHERE status IN ('QUEUED','RUNNING')) THEN
        RAISE EXCEPTION 'finish or cancel active evaluations before rollback';
    END IF;
END $$;
DROP TABLE agent_eval_jobs;
UPDATE lamp_schema_version SET version=37 WHERE id=1 AND version=38;
COMMIT;
