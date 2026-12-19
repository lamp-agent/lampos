package gateway

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/lamp-agent/lampos/gateway/agenteval"
)

func checkCorePlatformSchema(ctx context.Context, db *sql.DB, harness bool) error {
	if _, err := db.ExecContext(ctx, `SELECT s.agent_id,s.delegation_ceiling,b.enabled,v.version,v.memory_policy,
		v.remote_tools,v.ifc_policy,v.block_unaligned,v.allowed_egress_domains,m.scope,m.agent_id,e.cached_prompt_tokens
		FROM sessions s CROSS JOIN user_agent_bindings b CROSS JOIN agent_versions v
		CROSS JOIN memories m CROSS JOIN session_events e LIMIT 0`); err != nil {
		return fmt.Errorf("check Agent platform schema (apply the complete PostgreSQL schema): %w", err)
	}
	if harness {
		if err := agenteval.CheckGenerationSchema(ctx, db); err != nil {
			return fmt.Errorf("check speculative generations (apply PostgreSQL 0016): %w", err)
		}
		if err := checkBrowserWorkflowSchema(ctx, db); err != nil {
			return fmt.Errorf("check browser workflows (apply PostgreSQL migration 0017): %w", err)
		}
		if err := checkInteropSchema(ctx, db); err != nil {
			return fmt.Errorf("check Agent interoperability (apply PostgreSQL migration 0018): %w", err)
		}
	}
	if err := checkIFCSchema(ctx, db); err != nil {
		return fmt.Errorf("check runtime IFC schema (apply PostgreSQL migration 0015): %w", err)
	}
	if _, err := db.ExecContext(ctx, `SELECT r.run_kind,s.last_weaved_seq_no,p.revision,m.child_run_id,t.slot_key,b.retry_at
		FROM agent_runs r, sessions s, session_plans p, swarm_members m, trigger_firings t, swarm_budget_jobs b LIMIT 0`); err != nil {
		return fmt.Errorf("check scheduling, plans and swarm schema: %w", err)
	}
	if _, err := db.ExecContext(ctx, `SELECT r.cached_prompt_tokens,r.origin_event_seq,s.app_id,s.topology,e.participant,
		q.position,i.applied_step,a.daily_token_quota,x.delivery_mode,o.state
		FROM agent_runs r CROSS JOIN sessions s CROSS JOIN session_events e CROSS JOIN session_turn_queue q
		CROSS JOIN steer_inbox i CROSS JOIN tenant_apps a CROSS JOIN external_message_receipts x CROSS JOIN outbox_events o LIMIT 0`); err != nil {
		return fmt.Errorf("check PaaS runtime schema (apply the complete PostgreSQL schema): %w", err)
	}
	if _, err := db.ExecContext(ctx, `SELECT u.data_region,u.erasing,a.data_region,j.owner_hash,j.epoch,b.fingerprint
		FROM users u,tenant_apps a,erasure_jobs j,erasure_storage_binding b LIMIT 0`); err != nil {
		return fmt.Errorf("check storage and erasure schema (apply PostgreSQL migration 0020): %w", err)
	}
	if _, err := db.ExecContext(ctx, "SELECT p.manifest,h.descriptors FROM extension_packages p,plugin_process_health h LIMIT 0"); err != nil {
		return fmt.Errorf("check extension registry (apply PostgreSQL migration 0019): %w", err)
	}
	return nil
}

// Fail at startup if a worker would lose evidence or fail to commit an
// otherwise completed browser operation against an incomplete deployment.
func checkBrowserWorkflowSchema(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `SELECT runs.browser_trace_incomplete, a.trace_id, a.action, a.workflow_operation_id, r.skill_digest,
		r.operation_id, r.outcome, r.receipt, w.workflow, f.broken_skill_digest, f.failed_step, f.recovery_run_id
		FROM agent_runs runs, browser_action_traces a, browser_workflow_receipts r, evolution_browser_workflows w, friction_signals f LIMIT 0`)
	return err
}

func checkIFCSchema(ctx context.Context, db *sql.DB) error {
	var guarded bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM pg_catalog.pg_trigger t
		JOIN pg_catalog.pg_attribute a ON a.attrelid=t.tgrelid AND a.attnum=ANY(t.tgattr)
		WHERE t.tgrelid='agent_runs'::regclass AND t.tgname='guard_run_taint'
		AND t.tgenabled IN ('O','A') AND a.attname='taint_state' AND NOT a.attisdropped
	)`).Scan(&guarded)
	if err != nil {
		return err
	}
	if !guarded {
		return errors.New("missing or disabled agent_runs.taint_state guard")
	}
	return nil
}

func checkInteropSchema(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `SELECT d.interop_config, a.interop_config, r.agent_id, r.app_id, r.window_start, r.used,
		t.scope_key, t.task_id, t.request_hash, t.session_id, t.run_id, t.protocol,
		p.scope_key, p.task_id, p.run_id, p.push_id, p.signing_key, p.endpoint, o.a2a_push_id
		FROM agent_definitions d,tenant_apps a,interop_rate_limits r,interop_tasks t,a2a_push_configs p,outbox_events o LIMIT 0`); err != nil {
		return err
	}
	var ready bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM pg_catalog.pg_trigger
		WHERE tgrelid='agent_runs'::regclass AND tgname='run_a2a_push'
		AND tgfoid='lamp_capture_a2a_push()'::regprocedure AND tgenabled IN ('O','A') AND NOT tgisinternal)`).Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return errors.New("A2A outbox trigger is inactive")
	}
	return nil
}
