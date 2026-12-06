BEGIN;

ALTER TABLE agent_runs
    ADD COLUMN crash_takeover_count integer NOT NULL DEFAULT 0 CHECK (crash_takeover_count>=0),
    ADD COLUMN checkpoint_phase text NOT NULL DEFAULT '' CHECK (checkpoint_phase IN ('','STEP_COMMITTED','MODEL_TURN_SAVED','TOOL_DISPATCHING')),
    DROP CONSTRAINT agent_runs_status_check,
    ADD CONSTRAINT agent_runs_status_check CHECK (status IN
        ('QUEUED','RUNNING','WAITING_REMOTE_JOB','WAITING_TIMER','WAITING_APPROVAL','COMPLETED','FAILED','CANCELED','QUARANTINED_POISON_PILL'));
DROP INDEX agent_runs_active_session;
DROP INDEX agent_runs_active_parent;
CREATE INDEX agent_runs_active_session ON agent_runs (session_id,enqueue_no)
    WHERE status NOT IN ('COMPLETED','FAILED','CANCELED','QUARANTINED_POISON_PILL');
CREATE INDEX agent_runs_active_parent ON agent_runs (parent_session_id,enqueue_no)
    WHERE mode='queued' AND status NOT IN ('COMPLETED','FAILED','CANCELED','QUARANTINED_POISON_PILL');
CREATE INDEX agent_runs_waiting_approval ON agent_runs (session_id,enqueue_no)
    WHERE status='WAITING_APPROVAL';

CREATE TABLE run_inner_calls (
    run_id uuid NOT NULL REFERENCES agent_runs(id),
    model_step integer NOT NULL CHECK (model_step>0),
    outer_call_id text NOT NULL CHECK (octet_length(outer_call_id) BETWEEN 1 AND 256),
    call_index integer NOT NULL CHECK (call_index BETWEEN 1 AND 25),
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint)=32),
    effect_class text NOT NULL CHECK (effect_class IN ('READ_ONLY','IDEMPOTENT','EXTERNAL_MUTATION')),
    idempotency_key text NOT NULL CHECK (idempotency_key ~ '^[a-f0-9]{64}$'),
    dispatch_epoch bigint NOT NULL CHECK (dispatch_epoch>0),
    output bytea CHECK (octet_length(output) BETWEEN 1 AND 65536),
    is_error boolean NOT NULL DEFAULT false CHECK (NOT is_error OR output IS NOT NULL),
    retry_authorized boolean NOT NULL DEFAULT false CHECK (NOT retry_authorized OR (effect_class='EXTERNAL_MUTATION' AND output IS NULL)),
    PRIMARY KEY (run_id,model_step,outer_call_id,call_index)
);

ALTER TABLE agent_runs ADD COLUMN personal_computer_used boolean NOT NULL DEFAULT false;

COMMIT;
