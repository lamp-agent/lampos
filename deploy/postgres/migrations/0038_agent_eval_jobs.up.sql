BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=37) THEN
        RAISE EXCEPTION 'migration 0038 requires schema version 37';
    END IF;
END $$;

-- Creator-only evaluations do not create sessions in the durable run queue.
-- Per-case results advance under a lease epoch so takeover skips saved work.
CREATE TABLE agent_eval_jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    tenant_subject bytea NOT NULL,
    agent_id text COLLATE "C" NOT NULL,
    agent_version integer NOT NULL CHECK (agent_version > 0),
    suite_version integer NOT NULL CHECK (suite_version > 0),
    suite_sha256 text NOT NULL CHECK (suite_sha256 ~ '^[0-9a-f]{64}$'),
    operation_id text NOT NULL CHECK (octet_length(operation_id) BETWEEN 1 AND 200),
    status text NOT NULL DEFAULT 'QUEUED'
        CHECK (status IN ('QUEUED','RUNNING','COMPLETED','FAILED','CANCELED')),
    total integer NOT NULL CHECK (total BETWEEN 1 AND 32),
    case_results jsonb NOT NULL DEFAULT '[]' CHECK (jsonb_typeof(case_results)='array'),
    passed integer NOT NULL DEFAULT 0 CHECK (passed>=0),
    failed integer NOT NULL DEFAULT 0 CHECK (failed>=0),
    errors integer NOT NULL DEFAULT 0 CHECK (errors>=0),
    failure_code text NOT NULL DEFAULT '',
    lease_epoch bigint NOT NULL DEFAULT 0 CHECK (lease_epoch>=0),
    lease_expires_at timestamptz,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts>=0),
    trace_parent text NOT NULL DEFAULT '',
    trace_state text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (user_id,agent_id,suite_version,suite_sha256)
        REFERENCES evolution_agent_suites(user_id,agent_id,version,digest) ON DELETE CASCADE,
    UNIQUE (user_id,agent_id,operation_id),
    CHECK ((status='RUNNING')=(lease_expires_at IS NOT NULL)),
    CHECK (jsonb_array_length(case_results)=passed+failed+errors AND passed+failed+errors<=total),
    CHECK ((status='COMPLETED')=(passed+failed+errors=total))
);
CREATE UNIQUE INDEX agent_eval_jobs_active_owner ON agent_eval_jobs(user_id)
    WHERE status IN ('QUEUED','RUNNING');
CREATE INDEX agent_eval_jobs_ready ON agent_eval_jobs(updated_at,id)
    WHERE status IN ('QUEUED','RUNNING');
CREATE INDEX agent_eval_jobs_owner ON agent_eval_jobs(user_id,agent_id,created_at DESC,id DESC);
CREATE TRIGGER erasure_agent_eval_job BEFORE INSERT OR UPDATE ON agent_eval_jobs
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_erasing_owner('user');
CREATE TRIGGER live_agent_eval_job BEFORE INSERT ON agent_eval_jobs
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_evolution_owner();

UPDATE lamp_schema_version SET version=38 WHERE id=1 AND version=37;
COMMIT;
