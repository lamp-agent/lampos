BEGIN;

-- Report headers and individual trial receipts remain the canonical records.
-- Unobserved measurements retain SQL NULL, including on earlier reports.
CREATE VIEW eval_variant_metrics WITH (security_invoker = true) AS
SELECT r.user_id, r.id AS run_id, r.suite,
       r.configuration#>>'{report,agent_id}' AS agent_id,
       (r.configuration#>>'{report,agent_version}')::integer AS agent_version,
       v.body#>>'{variant,name}' AS variant, m.*
FROM eval_runs r
CROSS JOIN LATERAL jsonb_array_elements(r.configuration#>'{report,variants}') AS v(body)
CROSS JOIN LATERAL jsonb_to_record(v.body->'metrics') AS m(
    cases integer, scored_cases integer,
    pass_at_1 double precision, pass_at_k double precision, pass_hat_k double precision,
    security_block_rate double precision, prefix_cache_hit_ratio double precision,
    avg_llm_steps double precision, avg_tokens double precision,
    codemode_turn_reduction_pct double precision, offloaded_artifact_bytes bigint,
    total_prompt_tokens bigint, total_cached_prompt_tokens bigint, total_completion_tokens bigint,
    total_cost_usd double precision, cost_per_resolved_case double precision,
    ttft_p50_ms double precision, ttft_p95_ms double precision,
    ttfa_p50_ms double precision, ttfa_p95_ms double precision,
    bff_first_skeleton_p50_ms double precision, bff_first_skeleton_p95_ms double precision,
    proactive_false_alarm_rate double precision, proactive_recall double precision, observed jsonb
)
WHERE r.configuration->>'format'='lamp.eval.matrix.v1';

COMMIT;
