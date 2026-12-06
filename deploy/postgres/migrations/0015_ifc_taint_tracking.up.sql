BEGIN;

ALTER TABLE agent_versions
    ADD COLUMN ifc_policy text NOT NULL DEFAULT 'STRICT_HITL'
        CHECK (ifc_policy IN ('STRICT_HITL','CLEAN_ROOM_VERIFY_THEN_HITL','AUDIT_ONLY')),
    ADD COLUMN block_unaligned boolean NOT NULL DEFAULT false,
    ADD COLUMN allowed_egress_domains jsonb NOT NULL DEFAULT '[]'::jsonb
        CHECK (jsonb_typeof(allowed_egress_domains) = 'array'),
    ADD CONSTRAINT agent_versions_ifc_domain_limit CHECK (jsonb_array_length(allowed_egress_domains) <= 128);

-- Scheduler and IM admissions also insert runs directly. Generate a fresh
-- 128-bit boundary for every such row, including rows in a batch insert.
ALTER TABLE agent_runs ADD COLUMN taint_state jsonb NOT NULL DEFAULT
    jsonb_build_object(
        'boundary_nonce', left(encode(sha256(uuid_send(gen_random_uuid()) || uuid_send(gen_random_uuid())), 'hex'), 32),
        'is_tainted', false, 'tainted_at_step', 0,
        'taint_sources', '[]'::jsonb, 'trusted_domains', '[]'::jsonb, 'search_url_hashes', '[]'::jsonb
    ),
    ADD CONSTRAINT agent_runs_ifc_state CHECK (
        jsonb_typeof(taint_state) = 'object'
        AND taint_state ?& ARRAY['boundary_nonce','is_tainted','tainted_at_step','taint_sources','trusted_domains','search_url_hashes']
        AND jsonb_typeof(taint_state->'boundary_nonce') = 'string'
        AND taint_state->>'boundary_nonce' ~ '^[0-9a-f]{32}$'
        AND jsonb_typeof(taint_state->'is_tainted') = 'boolean'
        AND jsonb_typeof(taint_state->'tainted_at_step') = 'number'
        AND taint_state->>'tainted_at_step' ~ '^[0-9]+$'
        AND jsonb_array_length(taint_state->'taint_sources') <= 32
        AND jsonb_array_length(taint_state->'trusted_domains') <= 128
        AND jsonb_array_length(taint_state->'search_url_hashes') <= 128
        AND (taint_state->'is_tainted' = 'true'::jsonb OR
             (taint_state->>'tainted_at_step' = '0' AND taint_state->'taint_sources' = '[]'::jsonb
              AND taint_state->'search_url_hashes' = '[]'::jsonb))
    );

-- The worker merges under the run lease lock. Protect the same invariants
-- from other writers, even if they submit a stale full-state replacement.
CREATE FUNCTION lamp_guard_run_taint() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.taint_state->'boundary_nonce' <> OLD.taint_state->'boundary_nonce'
       OR NOT ((NEW.taint_state->'taint_sources') @> (OLD.taint_state->'taint_sources'))
       OR NOT ((NEW.taint_state->'search_url_hashes') @> (OLD.taint_state->'search_url_hashes'))
       OR NOT ((NEW.taint_state->'trusted_domains') @> (OLD.taint_state->'trusted_domains'))
       OR (OLD.taint_state->'is_tainted' = 'true'::jsonb AND (
              NEW.taint_state->'is_tainted' <> 'true'::jsonb
              OR NEW.taint_state->'tainted_at_step' <> OLD.taint_state->'tainted_at_step'
              OR NEW.taint_state->'trusted_domains' <> OLD.taint_state->'trusted_domains'
           )) THEN
        RAISE EXCEPTION 'invalid run taint transition' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER guard_run_taint BEFORE UPDATE OF taint_state ON agent_runs
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_run_taint();

COMMIT;
