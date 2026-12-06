package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/evolution/workflow"
)

// BrowserEvidence is a short fenced read. No transaction survives model
// inference or CAS I/O. SaveProposals repeats the read under its own fence.
func (s *Postgres) BrowserEvidence(ctx context.Context, l wire.Lease, signal string) (workflow.Evidence, error) {
	w, err := s.work(ctx, l)
	if err != nil {
		return workflow.Evidence{}, err
	}
	defer w.Rollback()
	if !w.current() {
		return workflow.Evidence{}, api.ErrConflict
	}
	return w.browserEvidence(ctx, signal)
}

func (w work) browserEvidence(ctx context.Context, signal string) (workflow.Evidence, error) {
	var e workflow.Evidence
	if !slices.Contains(w.d.policy.AllowedTargets, wire.SkillCrystallization) {
		return e, api.ErrForbidden
	}
	var run, sid string
	var since int
	// Only the origin event in a personal, direct owner turn can bind a
	// parameter. A public participant, delegation or business actor cannot.
	err := w.QueryRowContext(ctx, `SELECT f.run_id,f.session_id,u.text_content,coalesce(f.broken_skill_digest,''),coalesce(f.failed_step,0),coalesce(last_job.checkpoint_step,0)
 FROM friction_signals f
 JOIN sessions s ON s.id=f.session_id AND s.agent_id=f.agent_id AND s.app_id IS NULL AND s.topology='DIRECT' AND s.parent_session_id IS NULL
 JOIN dots d ON d.id=s.dot_id AND d.user_id=f.user_id
 JOIN user_agent_bindings b ON b.user_id=f.user_id AND b.agent_id=f.agent_id AND b.enabled
 JOIN agent_runs r ON r.id=f.run_id AND r.session_id=s.id AND r.user_id=f.user_id AND r.dot_id=d.id
 JOIN evolution_run_outcomes o ON o.run_id=r.id AND o.session_id=s.id AND o.user_id=f.user_id AND o.agent_id=f.agent_id AND o.agent_version=f.agent_version AND NOT o.failed
 JOIN session_events u ON u.session_id=s.id AND u.seq_no=f.event_seq AND u.seq_no::text=r.checkpoint->>'OriginSeq'
 LEFT JOIN LATERAL (SELECT checkpoint_step,skill_digest,failed_step,outcome FROM browser_workflow_receipts
   WHERE run_id=r.id AND session_id=s.id AND user_id=f.user_id AND agent_id=f.agent_id AND agent_version=f.agent_version
   ORDER BY checkpoint_step DESC,receipt_index DESC LIMIT 1) last_job ON true
 WHERE f.id=$1 AND f.campaign_id=$2 AND f.user_id=$3 AND f.agent_id=$4 AND f.agent_version=$5
 AND r.origin='USER_TURN' AND r.status='COMPLETED' AND r.run_kind='TURN' AND r.parent_session_id IS NULL AND s.delegation_ceiling IS NULL
 AND NOT r.browser_trace_incomplete
 AND u.seq_no<=coalesce(s.active_head_seq_no,s.last_seq_no)
 AND (u.seq_no>=s.tail_start_seq_no OR EXISTS (SELECT FROM session_event_segments seg
      WHERE seg.view_session_id=s.id AND seg.source_session_id=s.id AND u.seq_no BETWEEN seg.first_seq AND seg.last_seq))
 AND u.role='user' AND u.participant IS NULL AND u.bot_hop_count=0 AND u.subtype='' AND octet_length(u.text_content) BETWEEN 1 AND 16384
 AND coalesce(u.tool_payload->>'lamp_delegated','false')='false' AND coalesce(u.tool_payload->>'lamp_scheduled','false')='false'
 AND coalesce(u.tool_payload->>'lamp_untrusted_source','')='' AND coalesce(u.tool_payload#>>'{lamp_activity,untrusted_source}','')=''
 AND ((f.kind='BROWSER_WORKFLOW_READY' AND last_job.checkpoint_step IS NULL) OR
   (f.kind='CRYSTALLIZED_SKILL_DRIFT' AND f.recovery_run_id=r.id AND f.broken_skill_digest=last_job.skill_digest
    AND f.failed_step=last_job.failed_step AND last_job.outcome='dom_drift_fallback'))
 AND NOT EXISTS (SELECT FROM friction_signals bad WHERE bad.run_id=r.id AND bad.kind IN ('EXPLICIT_NEGATIVE_FEEDBACK','USER_REWIND'))`,
		signal, w.c.ID, w.d.user, w.c.AgentID, w.c.BaselineVersion).Scan(&run, &sid, &e.Request.OwnerPrompt, &e.BrokenDigest, &e.Request.FailedStep, &since)
	if errors.Is(err, sql.ErrNoRows) {
		return e, wire.ErrUnresolvedEvidence
	}
	if err != nil {
		return e, err
	}
	// The manifest supplies the already verified prefix. Only interactive
	// actions following the last drift may contribute a replacement suffix.
	rows, err := w.QueryContext(ctx, `SELECT trace_id,target_domain,action FROM browser_action_traces WHERE run_id=$1 AND session_id=$2
 AND user_id=$3 AND agent_id=$4 AND agent_version=$5 AND workflow_operation_id IS NULL AND checkpoint_step>=$6
 ORDER BY checkpoint_step,action_index LIMIT 33`, run, sid, w.d.user, w.c.AgentID, w.c.BaselineVersion, since)
	if err != nil {
		return e, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, domain string
		var raw []byte
		if err := rows.Scan(&id, &domain, &raw); err != nil {
			return e, err
		}
		var a browserflow.BrowserActionTrace
		if len(raw) > 128<<10 || json.Unmarshal(raw, &a) != nil || a.Validate() != nil || !a.Success || a.RunID != run || a.SessionID != sid || a.TargetDomain != domain ||
			a.TraceID != id || id != browserflow.TraceID(run, sid, w.c.AgentID, w.c.BaselineVersion, a.OperationID) {
			return e, wire.ErrUnresolvedEvidence
		}
		e.Request.Steps = append(e.Request.Steps, a)
	}
	if err := rows.Err(); err != nil {
		return e, err
	}
	if len(e.Request.Steps) > 32 || len(e.Request.Steps) == 0 || (since == 0 && len(e.Request.Steps) < 4) {
		return e, wire.ErrUnresolvedEvidence
	}
	e.Request.TrustLevel, e.Request.Successful = api.TrustedOwner, true
	if since == 0 {
		e.Request.SourceTokens, err = w.browserTokens(ctx, run, sid, e.Request.Steps)
	}
	return e, err
}

// Count only planning events uniquely attributable to the observed actions.
// The first browser turn is common to both paths. Batched calls share one
// assistant receipt, and cached prompt tokens are already in input_tokens.
func (w work) browserTokens(ctx context.Context, run, sid string, trace []browserflow.BrowserActionTrace) (int64, error) {
	rows, err := w.QueryContext(ctx, `SELECT e.id,e.input_tokens,e.output_tokens,j.data->>'step',j.data->>'call_id',j.data->>'tool_name'
 FROM run_stream_events j JOIN session_events e ON e.session_id=j.session_id AND e.id::text=j.data->>'event_id'
 WHERE j.session_id=$1 AND j.run_id=$2 AND j.event_type='tool.call' AND e.role='assistant' AND e.modality='TOOL'
 ORDER BY j.seq_no LIMIT 513`, sid, run)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	matched := make(map[string]bool)
	for _, a := range trace {
		matched[a.OperationID] = false
	}
	type batch struct {
		tokens int64
		mixed  bool
	}
	batches := make(map[string]batch)
	var first string
	var count int
	for rows.Next() {
		count++
		var event, call, tool string
		var step int
		var input, output int64
		if err := rows.Scan(&event, &input, &output, &step, &call, &tool); err != nil {
			return 0, err
		}
		if count > 512 || step < 1 || input > math.MaxInt64-output {
			return 0, nil
		}
		key := api.ToolIdempotencyKey(run, step, call)
		b := batches[event]
		if _, ok := matched[key]; ok && strings.HasPrefix(tool, "computer_browser_") {
			matched[key] = true
			if first == "" {
				first = event
			}
			b.tokens = input + output
		} else {
			b.mixed = true
		}
		batches[event] = b
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	for _, ok := range matched {
		if !ok {
			return 0, nil
		}
	}
	var total int64
	for id, b := range batches {
		if id == first || b.mixed {
			continue
		}
		if b.tokens == 0 || b.tokens > math.MaxInt64-total {
			return 0, nil
		}
		total += b.tokens
	}
	return total, nil
}
