BEGIN;
SET LOCAL lock_timeout = '5s';

DROP TRIGGER stamp_swarm_join ON swarm_groups;
DROP FUNCTION lamp_stamp_swarm_join();
DROP TRIGGER stamp_swarm_completion ON swarm_members;
DROP FUNCTION lamp_stamp_swarm_completion();
ALTER TABLE swarm_members DROP COLUMN completion_order, DROP COLUMN barrier_finished_at;
ALTER TABLE swarm_groups DROP COLUMN created_at, DROP COLUMN joined_at, DROP COLUMN completed_member_count;
DROP TABLE agent_run_usage_receipts;
DROP TABLE agent_run_edges;
ALTER TABLE agent_runs
    DROP COLUMN cost_anomaly_claimed,
    DROP COLUMN agent_version,
    DROP COLUMN delegation_kind,
    DROP COLUMN allocated_token_budget,
    DROP COLUMN offloaded_artifact_bytes,
    DROP COLUMN returned_summary_chars,
    DROP COLUMN bot_hop_count,
    DROP COLUMN self_input_tokens,
    DROP COLUMN self_cached_tokens,
    DROP COLUMN self_output_tokens,
    DROP COLUMN self_tool_calls,
    DROP COLUMN self_cost_micros,
    DROP COLUMN self_verifier_calls,
    DROP COLUMN self_unpriced_calls,
    DROP COLUMN subtree_input_tokens,
    DROP COLUMN subtree_cached_tokens,
    DROP COLUMN subtree_output_tokens,
    DROP COLUMN subtree_tool_calls,
    DROP COLUMN subtree_cost_micros,
    DROP COLUMN subtree_verifier_calls,
    DROP COLUMN subtree_unpriced_calls,
    DROP COLUMN subtree_child_runs;

COMMIT;
