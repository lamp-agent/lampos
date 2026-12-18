package compliance

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
)

// FenceSQL runs in the erasure admission transaction, after the durable job
// has been inserted. The same lock is taken by the bootstrap trigger, including
// when the user or its primary session does not yet exist.
func FenceSQL(ctx context.Context, tx *sql.Tx, owner api.Scope) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, ownerLockSQL,
		owner.TenantID, owner.UserID); err != nil {
		return fmt.Errorf("serialize erasure: %w", err)
	}
	id, err := lockedOwner(ctx, tx, owner, false)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM auth_refresh_grants WHERE tenant_subject=$1 AND user_subject=$2`, owner.TenantID, owner.UserID); err != nil {
		return fmt.Errorf("revoke refresh grants: %w", err)
	}
	if id == "" {
		return nil
	}
	// Stop timers and swarm fan-in before canceling their children. A normal
	// cancellation may enqueue notifications, so remove them before commit.
	return execOwner(ctx, tx, id, []string{
		`UPDATE users SET erasing=true WHERE id=$1`,
		`UPDATE triggers SET status='CANCELED',next_fire_at=NULL,revision=revision+1 WHERE status='ACTIVE' AND session_id IN (` + ownerSessions + `)`,
		`UPDATE swarm_groups SET status='TIMED_OUT' WHERE status='RUNNING' AND parent_session_id IN (` + ownerSessions + `)`,
		`UPDATE agent_runs SET status='CANCELED',lease_epoch=lease_epoch+1,lease_owner=NULL,lease_expires_at=NULL,wake_at=NULL,updated_at=clock_timestamp()
    WHERE user_id=$1 AND status NOT IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL')`,
		`UPDATE evolution_campaigns SET status='FAILED',worker=NULL,lease_expires_at=NULL,epoch=epoch+1
     WHERE user_id=$1 AND status IN ('QUEUED','RUNNING','PENDING_APPROVAL','CANARY_ACTIVE')`,
		`UPDATE agent_definitions SET status='ARCHIVED' WHERE owner_user_id=$1`,
		`DELETE FROM outbox_events WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM a2a_push_configs WHERE session_id IN (` + ownerSessions + `)`,
		`UPDATE edge_devices SET status='REVOKED',online_until=NULL,online_mount_id=NULL,connected_gateway_id=NULL,connection_id=NULL WHERE user_id=$1`,
	})
}

func lockedOwner(ctx context.Context, tx *sql.Tx, owner api.Scope, requireFence bool) (string, error) {
	var admitted bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM erasure_jobs
     WHERE owner_hash=`+hashSQL+` AND completed_at IS NULL
     AND (NOT $3::boolean OR (step=3 AND claim_until>clock_timestamp())))`,
		owner.TenantID, owner.UserID, requireFence).Scan(&admitted); err != nil {
		return "", fmt.Errorf("read erasure admission: %w", err)
	}
	if !admitted {
		return "", fmt.Errorf("missing erasure admission: %w", api.ErrConflict)
	}
	var id string
	var fenced bool
	err := tx.QueryRowContext(ctx, `SELECT id,erasing FROM users WHERE tenant_id=sha256(convert_to($1,'UTF8')) AND subject=$2 FOR UPDATE`, owner.TenantID, owner.UserID).Scan(&id, &fenced)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("lock erasure owner: %w", err)
	}
	if requireFence && !fenced {
		return "", fmt.Errorf("unfenced erasure: %w", api.ErrConflict)
	}
	return id, nil
}

const ownerDots = "SELECT id FROM dots WHERE user_id=$1"
const ownerSessions = "SELECT id FROM sessions WHERE dot_id IN (" + ownerDots + ")"
const ownerRuns = "SELECT id FROM agent_runs WHERE user_id=$1"
const ownerTriggers = "SELECT id FROM triggers WHERE session_id IN (" + ownerSessions + ")"

// PurgeSQL removes the canonical records only after the non-SQL planes have
// consumed their manifests. Commit its work together with the job checkpoint.
// The FK graph is also a completeness check: do not disable triggers or force
// cascades across principals to turn inconsistent references into success.
func PurgeSQL(ctx context.Context, tx *sql.Tx, owner api.Scope) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	id, err := lockedOwner(ctx, tx, owner, true)
	if err != nil {
		return err
	}
	if err = purgeSubject(ctx, tx, owner); err != nil {
		return err
	}
	if id == "" {
		return nil
	}
	if _, err = tx.ExecContext(ctx, `SET CONSTRAINTS sessions_parent_session_id_spawned_from_event_id_fkey,
    sessions_id_latest_summary_event_id_fkey,agent_latest_version_fk DEFERRED`); err != nil {
		return fmt.Errorf("defer erasure cycles: %w", err)
	}
	if err = execOwner(ctx, tx, id, []string{
		`SELECT set_config('lamp.erasing_user',$1,true)`,
		`DELETE FROM user_credentials WHERE user_id=$1`,
		`DELETE FROM trigger_event_buffer WHERE trigger_id IN (` + ownerTriggers + `)`,
		`DELETE FROM trigger_firings WHERE trigger_id IN (` + ownerTriggers + `)`,
		`DELETE FROM triggers WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM swarm_budget_intents WHERE parent_id IN (` + ownerRuns + `)`,
		`DELETE FROM swarm_members WHERE swarm_group_id IN (SELECT id FROM swarm_groups WHERE parent_run_id IN (` + ownerRuns + `))`,
		`DELETE FROM swarm_groups WHERE parent_run_id IN (` + ownerRuns + `)`,
		`DELETE FROM run_inner_calls WHERE run_id IN (` + ownerRuns + `)`,
		`DELETE FROM memory_weave_plans WHERE run_id IN (` + ownerRuns + `)`,
		`DELETE FROM browser_action_traces WHERE user_id=$1`,
		`DELETE FROM browser_workflow_receipts WHERE user_id=$1`,
		`DELETE FROM evolution_observation_inbox WHERE user_id=$1`,
		`DELETE FROM evolution_run_outcomes WHERE user_id=$1`,
		`DELETE FROM friction_signals WHERE user_id=$1`,
		`DELETE FROM evolution_candidates WHERE campaign_id IN (SELECT id FROM evolution_campaigns WHERE user_id=$1)`,
		`DELETE FROM evolution_campaigns WHERE user_id=$1`,
		// Immutable suite versions require this active claim. Evaluation
		// jobs cascade only after the last campaign pin has been removed.
		`DELETE FROM evolution_agent_suites WHERE user_id=$1`,
		`DELETE FROM speculative_mutations WHERE user_id=$1`,
		`DELETE FROM session_timeline_operations WHERE user_id=$1`,
		`DELETE FROM workspace_checkpoints WHERE user_id=$1`,
		`DELETE FROM session_plan_items WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM session_plans WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM steer_inbox WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM session_turn_queue WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM external_message_receipts WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM outbox_events WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM a2a_push_configs WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM run_stream_events WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM session_stream_heads WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM call_stream_events WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM agent_runs WHERE user_id=$1`, // includes pending_media_jobs
		`DELETE FROM media_generation_receipts WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM artifacts WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM canvas_revisions WHERE dot_id IN (` + ownerDots + `)`,
		`DELETE FROM canvas_documents WHERE user_id=$1`,
		`DELETE FROM episodic_digests WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM user_core_memory_blocks WHERE user_id=$1`,
		// Remove graph edges before their provenance FKs would attempt to update
		// fenced rows. Entity rows cascade with the same owner's Dots below.
		`DELETE FROM memory_edges WHERE dot_id IN (` + ownerDots + `)`,
		`DELETE FROM memories WHERE dot_id IN (` + ownerDots + `)`,
		`DELETE FROM user_agent_bindings WHERE user_id=$1`,
		`DELETE FROM session_event_segments WHERE dot_id IN (` + ownerDots + `)`,
		`DELETE FROM session_events WHERE session_id IN (` + ownerSessions + `)`,
		`DELETE FROM sessions WHERE dot_id IN (` + ownerDots + `)`,
		`DELETE FROM dots WHERE user_id=$1`,
		`DELETE FROM edge_pair_requests WHERE approved_user_id=$1`,
		`DELETE FROM edge_workspace_mounts WHERE user_id=$1`,
		`DELETE FROM edge_devices WHERE user_id=$1`,
		`DELETE FROM eval_case_results WHERE run_id IN (SELECT id FROM eval_runs WHERE user_id=$1)`,
		`DELETE FROM eval_runs WHERE user_id=$1`,
		`DELETE FROM extension_packages WHERE agent_id IN (SELECT id FROM agent_definitions WHERE owner_user_id=$1)`,
		`DELETE FROM interop_rate_limits WHERE agent_id IN (SELECT id FROM agent_definitions WHERE owner_user_id=$1)`,
		deleteUnsharedVersions,
		`DELETE FROM agent_definitions a WHERE owner_user_id=$1 AND NOT EXISTS(SELECT FROM agent_versions v WHERE v.agent_id=a.id)`,
		// Preserve foreign sessions' identity, but no prompts, policy or executable assets.
		`UPDATE agent_versions SET system_prompt='',model_role_overrides='{}',harness_defaults='{}',tool_policy='{}',mounted_skills='[]',
    remote_tools='[]',handoff_agent_ids='[]',allowed_egress_domains='[]',ifc_policy=DEFAULT,block_unaligned=DEFAULT,
    sandbox_policy='NONE',memory_policy='NONE',delegation_contract=NULL,lifecycle_state='ARCHIVED'
    WHERE agent_id IN (SELECT id FROM agent_definitions WHERE owner_user_id=$1)`,
		`UPDATE agent_definitions SET owner_user_id=NULL,visibility='SYSTEM',status='ARCHIVED',evolution_policy=DEFAULT,interop_config=DEFAULT WHERE owner_user_id=$1`,
		`DELETE FROM users WHERE id=$1 AND erasing`,
	}); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `SET CONSTRAINTS sessions_parent_session_id_spawned_from_event_id_fkey,
    sessions_id_latest_summary_event_id_fkey,agent_latest_version_fk IMMEDIATE`)
	if err != nil {
		return fmt.Errorf("verify erasure cycles: %w", err)
	}
	return nil
}

// Remaining references after removing the owner's own sessions, agents and
// memories are other people's data. Retain their FKs, never cascade into them.
const deleteUnsharedVersions = `DELETE FROM agent_versions v USING agent_definitions a
 WHERE a.owner_user_id=$1 AND a.id=v.agent_id
 AND NOT EXISTS (SELECT FROM sessions WHERE agent_id=a.id)
 AND NOT EXISTS (SELECT FROM user_agent_bindings WHERE agent_id=a.id)
 AND NOT EXISTS (SELECT FROM memories WHERE agent_id=a.id)
 AND NOT EXISTS (SELECT FROM user_core_memory_blocks WHERE agent_id=a.id)
 AND NOT EXISTS (SELECT FROM memory_entities WHERE agent_id=a.id)
 AND NOT EXISTS (SELECT FROM memory_edges WHERE agent_id=a.id)
 AND NOT EXISTS (SELECT FROM triggers WHERE agent_id=a.id)
 AND NOT EXISTS (SELECT FROM canvas_documents WHERE agent_id=a.id)
 AND NOT EXISTS (SELECT FROM evolution_campaigns WHERE agent_id=a.id)
 AND NOT EXISTS (SELECT FROM evolution_observation_inbox WHERE agent_id=a.id)
 AND NOT EXISTS (SELECT FROM friction_signals WHERE agent_id=a.id)
 AND NOT EXISTS (SELECT FROM evolution_run_outcomes WHERE agent_id=a.id)
 AND NOT EXISTS (SELECT FROM browser_workflow_receipts WHERE agent_id=a.id)
 AND NOT EXISTS (SELECT FROM browser_action_traces WHERE agent_id=a.id)`

func execOwner(ctx context.Context, tx *sql.Tx, id string, statements []string) error {
	for i, q := range statements {
		if _, err := tx.ExecContext(ctx, q, id); err != nil {
			return fmt.Errorf("owner cleanup statement %d: %w", i+1, err)
		}
	}
	return nil
}

func purgeSubject(ctx context.Context, tx *sql.Tx, owner api.Scope) error {
	key := hands.OwnerKey(owner)
	var locked bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock($1)`, hands.SandboxLockKey(owner)).Scan(&locked); err != nil {
		return fmt.Errorf("lock computer cleanup: %w", err)
	}
	if !locked {
		return fmt.Errorf("computer in transition: %w", api.ErrConflict)
	}
	// A live reservation must be retired by the computer service. Deleting its
	// evidence would leave the node charged and hide an incomplete teardown.
	var active bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT FROM computer_reservations WHERE owner_key=decode($3,'hex') AND NOT released)
    OR EXISTS (SELECT FROM computer_sandbox_visits WHERE sandbox_id=$3 AND expires_at>clock_timestamp())
    OR EXISTS (SELECT FROM computer_pool_slots WHERE owner_tenant=$1 AND owner_user=$2 AND state<>'released')
    OR EXISTS (SELECT FROM computer_cluster_sandboxes WHERE owner_tenant=$1 AND owner_user=$2 AND (tier<>'COLD' OR phase<>'' OR gc_pending))`,
		owner.TenantID, owner.UserID, key).Scan(&active); err != nil {
		return fmt.Errorf("verify computer teardown: %w", err)
	}
	if active {
		return fmt.Errorf("computer cleanup pending: %w", api.ErrConflict)
	}
	for _, q := range []string{
		`DELETE FROM auth_refresh_grants WHERE tenant_subject=$1 AND user_subject=$2`,
		`DELETE FROM interop_tasks WHERE tenant_id=$1 AND user_id=$2`,
		`DELETE FROM proactive_inbox_items WHERE tenant_id=$1 AND user_id=$2`,
		`DELETE FROM memory_evidence_anchors WHERE tenant_id=$1 AND user_id=$2`,
		`DELETE FROM computer_pool_slots WHERE owner_tenant=$1 AND owner_user=$2 AND state='released'`,
		`DELETE FROM computer_reset_receipts WHERE sandbox_id IN (SELECT sandbox_id FROM computer_cluster_sandboxes WHERE owner_tenant=$1 AND owner_user=$2)`,
		`DELETE FROM computer_cluster_sandboxes WHERE owner_tenant=$1 AND owner_user=$2 AND tier='COLD' AND phase='' AND NOT gc_pending`,
	} {
		if _, err := tx.ExecContext(ctx, q, owner.TenantID, owner.UserID); err != nil {
			return fmt.Errorf("purge subject metadata: %w", err)
		}
	}
	return execOwner(ctx, tx, key, []string{
		`DELETE FROM computer_sandbox_visits WHERE sandbox_id=$1`,
		`DELETE FROM computer_reservations WHERE owner_key=decode($1,'hex') AND released`,
	})
}
