BEGIN;
SET LOCAL lock_timeout = '5s';

-- Keep additive counters on the run. Usage writes must never change updated_at,
-- fire state transition triggers or count cached input twice.
ALTER TABLE agent_runs
    ADD COLUMN cost_anomaly_claimed boolean NOT NULL DEFAULT false,
    ADD COLUMN agent_version integer NOT NULL DEFAULT 0,
    ADD COLUMN delegation_kind text NOT NULL DEFAULT '',
    ADD COLUMN allocated_token_budget bigint NOT NULL DEFAULT 0,
    ADD COLUMN offloaded_artifact_bytes bigint NOT NULL DEFAULT 0,
    ADD COLUMN returned_summary_chars bigint NOT NULL DEFAULT 0,
    ADD COLUMN bot_hop_count integer NOT NULL DEFAULT 0,
    ADD COLUMN self_input_tokens bigint NOT NULL DEFAULT 0,
    ADD COLUMN self_cached_tokens bigint NOT NULL DEFAULT 0,
    ADD COLUMN self_output_tokens bigint NOT NULL DEFAULT 0,
    ADD COLUMN self_tool_calls bigint NOT NULL DEFAULT 0,
    ADD COLUMN self_cost_micros bigint NOT NULL DEFAULT 0,
    ADD COLUMN self_verifier_calls bigint NOT NULL DEFAULT 0,
    ADD COLUMN self_unpriced_calls bigint NOT NULL DEFAULT 0,
    ADD COLUMN subtree_input_tokens bigint NOT NULL DEFAULT 0,
    ADD COLUMN subtree_cached_tokens bigint NOT NULL DEFAULT 0,
    ADD COLUMN subtree_output_tokens bigint NOT NULL DEFAULT 0,
    ADD COLUMN subtree_tool_calls bigint NOT NULL DEFAULT 0,
    ADD COLUMN subtree_cost_micros bigint NOT NULL DEFAULT 0,
    ADD COLUMN subtree_verifier_calls bigint NOT NULL DEFAULT 0,
    ADD COLUMN subtree_unpriced_calls bigint NOT NULL DEFAULT 0,
    ADD COLUMN subtree_child_runs bigint NOT NULL DEFAULT 0;

-- Only a newly admitted child can acquire an edge, under the parent's live
-- lease. The secondary index belongs to a new empty table on rollout.
CREATE TABLE agent_run_edges (
    child_run_id uuid PRIMARY KEY REFERENCES agent_runs(id) ON DELETE CASCADE,
    parent_run_id uuid NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    CHECK (parent_run_id <> child_run_id)
);
CREATE INDEX agent_run_edges_parent ON agent_run_edges(parent_run_id);

-- The digest is scoped to a run. Retain no raw provider IDs or tool arguments.
CREATE TABLE agent_run_usage_receipts (
    run_id uuid NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    operation_digest bytea NOT NULL CHECK (octet_length(operation_digest) = 32),
    input_tokens bigint NOT NULL CHECK (input_tokens >= 0),
    cached_tokens bigint NOT NULL CHECK (cached_tokens >= 0),
    output_tokens bigint NOT NULL CHECK (output_tokens >= 0),
    tool_calls bigint NOT NULL CHECK (tool_calls >= 0),
    cost_micros bigint NOT NULL CHECK (cost_micros >= 0),
    verifier_calls bigint NOT NULL CHECK (verifier_calls >= 0),
    unpriced_calls bigint NOT NULL CHECK (unpriced_calls >= 0),
    CHECK (cached_tokens <= input_tokens),
    PRIMARY KEY (run_id,operation_digest)
);

ALTER TABLE swarm_groups
    ADD COLUMN created_at timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN joined_at timestamptz,
    ADD COLUMN completed_member_count smallint NOT NULL DEFAULT 0;
ALTER TABLE swarm_groups ALTER COLUMN created_at SET DEFAULT clock_timestamp();
-- lamp_swarm_member_transition holds this group's row lock, then records
-- the member transition before resolving the barrier. Stamp that serialized
-- order in the same transaction. Late arrivals never acquire a position.
ALTER TABLE swarm_members
    ADD COLUMN completion_order smallint,
    ADD COLUMN barrier_finished_at timestamptz;

CREATE FUNCTION lamp_stamp_swarm_completion() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE swarm_groups SET completed_member_count = completed_member_count + 1
      WHERE id = NEW.swarm_group_id AND status = 'RUNNING'
      RETURNING completed_member_count INTO NEW.completion_order;
    IF FOUND THEN
        NEW.barrier_finished_at := clock_timestamp();
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER stamp_swarm_completion BEFORE UPDATE OF status ON swarm_members FOR EACH ROW
    WHEN (OLD.completion_order IS NULL AND OLD.status IS DISTINCT FROM NEW.status AND
          NEW.status IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL'))
    EXECUTE FUNCTION lamp_stamp_swarm_completion();

CREATE FUNCTION lamp_stamp_swarm_join() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.joined_at := clock_timestamp();
    RETURN NEW;
END $$;
CREATE TRIGGER stamp_swarm_join BEFORE UPDATE OF status ON swarm_groups FOR EACH ROW
    WHEN (OLD.status = 'JOINING' AND NEW.status IN ('COMPLETED','TIMED_OUT'))
    EXECUTE FUNCTION lamp_stamp_swarm_join();

COMMIT;
