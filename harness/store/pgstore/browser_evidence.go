package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// Only PostgreSQL supports opted-in evolution. The in-memory development
// registry has no consent policy and must not retain private browser evidence.
// Both the session and the current lease have already been locked by the caller.
func pgSaveBrowserEvidence(ctx context.Context, tx *sql.Tx, run contracts.Run, s harness.Session, step contracts.RunStep) error {
	if run.Origin != contracts.OriginUserTurn || run.Kind != contracts.KindTurn || s.ParentSessionID != "" || s.AppID != "" ||
		s.DelegationCeiling != "" || s.Topology != "DIRECT" {
		return nil
	}
	// Only set this flag, never clear it. A later lease, successful tool or
	// policy change cannot restore an action omitted from the original run.
	incomplete := func() error {
		_, err := tx.ExecContext(ctx, `UPDATE agent_runs SET browser_trace_incomplete=true
			WHERE id=$1 AND NOT browser_trace_incomplete`, run.ID)
		return err
	}
	if step.BrowserAgentVersion != s.AgentVersion {
		// A revision published during dispatch cannot acquire evidence collected
		// by the previous revision. The underlying tool result still commits.
		return incomplete()
	}
	var user string
	var rawMounts []byte
	err := tx.QueryRowContext(ctx, `SELECT r.user_id,v.mounted_skills FROM agent_runs r
		JOIN agent_definitions a ON a.id=$2 AND a.owner_user_id=r.user_id AND a.status='ACTIVE'
		JOIN agent_versions v ON v.agent_id=a.id AND v.version=$3 AND NOT v.rolled_back
		JOIN user_agent_bindings b ON b.user_id=r.user_id AND b.agent_id=a.id AND b.enabled
		WHERE r.id=$1 AND a.visibility IN ('PRIVATE','PUBLIC') AND a.evolution_policy->>'enabled'='true'
		 AND a.evolution_policy->>'mode' IN ('SUGGEST_ONLY','AUTO_CANARY')
		 AND a.evolution_policy->'allowed_targets' ? 'SKILL_CRYSTALLIZATION'`,
		run.ID, s.AgentID, s.AgentVersion).Scan(&user, &rawMounts)
	if errors.Is(err, sql.ErrNoRows) {
		// Do not retain evidence without consent. If the owner enables it
		// later in this turn, the remaining suffix is not a full episode.
		return incomplete()
	}
	if err != nil {
		return err
	}
	var mounts []api.MountedSkill
	if err := json.Unmarshal(rawMounts, &mounts); err != nil {
		return err
	}
	checkpoint := run.CheckpointStep + 1
	index := 0
	bound := func(trace browserflow.BrowserActionTrace) bool {
		return trace.RunID == run.ID && trace.SessionID == s.ID &&
			trace.TraceID == browserflow.TraceID(run.ID, s.ID, s.AgentID, s.AgentVersion, trace.OperationID)
	}
	save := func(trace browserflow.BrowserActionTrace, workflow string) error {
		data, err := json.Marshal(trace)
		if err != nil {
			return err
		}
		index++
		result, err := tx.ExecContext(ctx, `INSERT INTO browser_action_traces
			(run_id,session_id,user_id,agent_id,agent_version,checkpoint_step,action_index,trace_id,target_domain,workflow_operation_id,action)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,NULLIF($10,''),$11::jsonb) ON CONFLICT(run_id,trace_id) DO NOTHING`,
			run.ID, s.ID, user, s.AgentID, s.AgentVersion, checkpoint, index, trace.TraceID, trace.TargetDomain, workflow, string(data))
		if err != nil {
			return pgError(err)
		}
		if n, err := result.RowsAffected(); err != nil || n != 0 {
			return err
		}
		var same bool
		if err = tx.QueryRowContext(ctx, `SELECT action=$3::jsonb AND workflow_operation_id IS NOT DISTINCT FROM NULLIF($4,'')
			FROM browser_action_traces WHERE run_id=$1 AND trace_id=$2`, run.ID, trace.TraceID, string(data), workflow).Scan(&same); err != nil {
			return err
		}
		if !same {
			return api.ErrConflict
		}
		return nil
	}
	for i, receipt := range step.WorkflowReceipts {
		if receipt.OperationID == "" || len(receipt.OperationID) > 512 || receipt.Validate() != nil ||
			!slices.ContainsFunc(mounts, func(m api.MountedSkill) bool { return m.BundleDigest == receipt.Digest }) {
			return api.ErrInvalid
		}
		seen := make(map[string]bool, len(receipt.Trace))
		for _, trace := range receipt.Trace {
			if !bound(trace) || seen[trace.TraceID] {
				return api.ErrInvalid
			}
			seen[trace.TraceID] = true
		}
		// Do not duplicate live recovery details, screenshot paths or trace
		// payloads in the statistics table.
		summary := browserflow.Receipt{OperationID: receipt.OperationID, Digest: receipt.Digest, Outcome: receipt.Outcome,
			CompletedSteps: receipt.CompletedSteps, FailedStep: receipt.FailedStep, DurationMS: receipt.DurationMS,
			ActionUnconfirmed: receipt.ActionUnconfirmed}
		raw, err := json.Marshal(summary)
		if err != nil {
			return err
		}
		result, err := tx.ExecContext(ctx, `INSERT INTO browser_workflow_receipts
			(run_id,session_id,user_id,agent_id,agent_version,checkpoint_step,receipt_index,operation_id,skill_digest,outcome,failed_step,receipt)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,NULLIF($11::int,0),$12::jsonb) ON CONFLICT(run_id,operation_id) DO NOTHING`,
			run.ID, s.ID, user, s.AgentID, s.AgentVersion, checkpoint, i+1, receipt.OperationID, receipt.Digest,
			receipt.Outcome, receipt.FailedStep, string(raw))
		if err != nil {
			return pgError(err)
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			// A repeated dispatch must carry the same ordered recovery prefix,
			// even when the progress counters in the summary are unchanged.
			var prefix any
			if receipt.Outcome == browserflow.DOMDriftFallback {
				data, err := json.Marshal(receipt.Trace)
				if err != nil {
					return err
				}
				if len(receipt.Trace) == 0 {
					data = []byte("[]")
				}
				prefix = string(data)
			}
			var same bool
			if err := tx.QueryRowContext(ctx, `SELECT receipt=$3::jsonb AND agent_version=$4 AND
				($5::jsonb IS NULL OR $5::jsonb=(SELECT coalesce(jsonb_agg(action ORDER BY action_index),'[]'::jsonb)
				 FROM browser_action_traces WHERE run_id=$1 AND workflow_operation_id=$2))
				FROM browser_workflow_receipts WHERE run_id=$1 AND operation_id=$2`,
				run.ID, receipt.OperationID, string(raw), s.AgentVersion, prefix).Scan(&same); err != nil {
				return err
			}
			if !same {
				return api.ErrConflict
			}
			continue
		}
		if receipt.Outcome != browserflow.DOMDriftFallback {
			continue
		}
		for _, trace := range receipt.Trace {
			if err := save(trace, receipt.OperationID); err != nil {
				return err
			}
		}
	}
	for _, trace := range step.BrowserActions {
		if !bound(trace) || trace.Validate() != nil {
			return api.ErrInvalid
		}
		if err := save(trace, ""); err != nil {
			return err
		}
	}
	// Recovery may inspect the page and find the uncertain action had already
	// executed. A suffix without that action cannot safely replace the skill.
	if step.BrowserTraceIncomplete || slices.ContainsFunc(step.WorkflowReceipts, func(r browserflow.Receipt) bool { return r.ActionUnconfirmed }) {
		return incomplete()
	}
	return nil
}
