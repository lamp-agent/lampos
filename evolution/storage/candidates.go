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
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/mutator"
	"github.com/lamp-agent/lampos/evolution/workflow"
)

func (s *Postgres) SaveEvidence(ctx context.Context, l wire.Lease, cases []json.RawMessage) error {
	if len(cases) == 0 || len(cases) > 64 {
		return api.ErrInvalid
	}
	ids := make([]string, 0, len(cases))
	seen := map[string]bool{}
	for _, raw := range cases {
		var rec struct {
			ID string `json:"id"`
		}
		if len(raw) > 1<<20 || json.Unmarshal(raw, &rec) != nil || len(rec.ID) > 200 || strings.TrimSpace(rec.ID) == "" || seen[rec.ID] {
			return api.ErrInvalid
		}
		seen[rec.ID] = true
		ids = append(ids, rec.ID)
	}
	raw, _ := json.Marshal(cases)
	if len(raw) > 8<<20 {
		return api.ErrInvalid
	}
	keys, _ := json.Marshal(ids)
	w, err := s.work(ctx, l)
	if err != nil {
		return err
	}
	defer w.Rollback()
	if !w.current() {
		return api.ErrConflict
	}
	err = checked(w.ExecContext(ctx, `UPDATE evolution_campaigns SET harvested_cases=$4,harvested_case_ids=$5,updated_at=clock_timestamp() WHERE `+fence+` AND (harvested_cases='[]' OR harvested_cases=$4::jsonb)`, l.Campaign.ID, l.Worker, l.Epoch, string(raw), string(keys)))
	if err != nil {
		return err
	}
	return w.Commit()
}
func (s *Postgres) SaveProposals(ctx context.Context, l wire.Lease, diagnosis string, ps []wire.Proposal) ([]wire.Candidate, error) {
	w, err := s.work(ctx, l)
	if err != nil {
		return nil, err
	}
	defer w.Rollback()
	if !w.current() {
		return nil, api.ErrConflict
	}
	if ref := w.c.AgentSuite; ref != nil {
		var eligible bool
		if err := w.QueryRowContext(ctx, "SELECT lamp_canary_suite_eligible($1,$2,$3)", w.d.user, w.c.AgentID, ref.Version).Scan(&eligible); err != nil {
			return nil, err
		}
		if !eligible {
			return nil, api.ErrConflict
		}
	}
	offset := len(w.c.Candidates)
	count := w.d.policy.CandidateCount
	if offset != len(l.Campaign.Candidates) || offset%count != 0 || offset >= count*w.d.policy.GenerationLimit() {
		return nil, api.ErrConflict
	}
	// Bind even the first unscored generation: its diagnosis already used
	// measured baseline failures. A takeover cannot retrofit a missing pin.
	expected, err := s.requiredToolReplay(ctx, w.Tx, w.d.user, w.c)
	if err != nil {
		return nil, err
	}
	if l.Campaign.ToolReplayPolicy != expected {
		return nil, api.ErrConflict
	}
	if expected != w.c.ToolReplayPolicy {
		if offset != 0 || w.c.ToolReplayPolicy != "" {
			return nil, api.ErrConflict
		}
		if err := checked(w.ExecContext(ctx, `UPDATE evolution_campaigns SET policy=jsonb_set(policy,'{_tool_replay_policy}',to_jsonb($4::text))
 WHERE `+fence+` AND NOT (policy ? '_tool_replay_policy')`, w.c.ID, l.Worker, l.Epoch, expected)); err != nil {
			return nil, err
		}
	}
	// Freeze the holdout algorithm with the first proposal batch. An older
	// campaign with proposals but no marker must remain on its original split.
	if l.Campaign.TrainingPartition != w.c.TrainingPartition {
		if offset != 0 || w.c.TrainingPartition != "" || l.Campaign.TrainingPartition != arena.ConversationPartition {
			return nil, api.ErrConflict
		}
		if err := checked(w.ExecContext(ctx, `UPDATE evolution_campaigns SET policy=jsonb_set(policy,'{_training_partition}',to_jsonb($4::text))
 WHERE `+fence+` AND NOT (policy ? '_training_partition')`, w.c.ID, l.Worker, l.Epoch, l.Campaign.TrainingPartition)); err != nil {
			return nil, err
		}
	}
	for _, candidate := range w.c.Candidates {
		if candidate.Score == nil {
			return nil, api.ErrConflict
		}
	}
	if len(ps) != count || (len(w.c.CaseIDs) == 0 && w.c.AgentSuite == nil) || len(diagnosis) > 8192 {
		return nil, api.ErrInvalid
	}
	var base []byte
	err = w.QueryRowContext(ctx, `SELECT `+blueprintExpr+` FROM agent_versions v WHERE v.agent_id=$1 AND v.version=$2 AND v.lifecycle_state='ACTIVE'`, w.c.AgentID, w.c.BaselineVersion).Scan(&base)
	if err != nil {
		return nil, err
	}
	// Never take the mutable boundary from the worker's lease. The
	// authoritative history and the current policy must agree at write time.
	generated, err := promotedGuidance(ctx, w.Tx, w.d.user, w.c.AgentID, w.c.BaselineVersion, base)
	if err != nil {
		return nil, err
	}
	var revision int
	if err = w.QueryRowContext(ctx, "SELECT max(version) FROM agent_versions WHERE agent_id=$1", w.c.AgentID).Scan(&revision); err != nil {
		return nil, err
	}
	for i, p := range ps {
		reason := p.Rejection
		if reason == "" {
			var validation error
			if x := p.Browser; x != nil {
				evidence, loadErr := w.browserEvidence(ctx, x.SignalID)
				if loadErr != nil && !errors.Is(loadErr, wire.ErrUnresolvedEvidence) && !errors.Is(loadErr, api.ErrForbidden) {
					return nil, loadErr
				}
				if loadErr != nil || !slices.Contains(w.c.CaseIDs, x.CaseID) {
					validation = api.ErrForbidden
				} else {
					validation = workflow.Validate(base, w.d.policy, evidence, p)
				}
			} else {
				validation = mutator.ValidateProposalWithGuidance(base, w.d.policy, generated, p)
			}
			if validation != nil {
				reason = "candidate violates the authorized mutation contract"
			}
		}
		var version, score, diff any
		digests := "[]"
		if reason != "" {
			if len(reason) > 2048 {
				return nil, api.ErrInvalid
			}
			b, _ := json.Marshal(wire.Scorecard{Verdict: wire.Rejected, Reason: reason})
			score = string(b)
		} else {
			revision++
			version = revision
			if len(p.MutationDiff) > 0 {
				diff = string(p.MutationDiff)
			}
			if len(p.SkillDigests) > 0 {
				b, _ := json.Marshal(p.SkillDigests)
				digests = string(b)
			}
			// Rehydrate the candidate column list explicitly. Version, lineage and
			// lifecycle authority always come from the locked campaign.
			_, err = w.ExecContext(ctx, `INSERT INTO agent_versions(agent_id,version,system_prompt,model_role_overrides,harness_defaults,tool_policy,mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids,remote_tools,
      ifc_policy,block_unaligned,allowed_egress_domains,delegation_contract,lifecycle_state,parent_version)
   SELECT $1,$2,v.system_prompt,v.model_role_overrides,v.harness_defaults,v.tool_policy,v.mounted_skills,v.sandbox_policy,v.memory_policy,v.handoff_agent_ids,coalesce(v.remote_tools,'[]'::jsonb),
      v.ifc_policy,v.block_unaligned,v.allowed_egress_domains,v.delegation_contract,'CANDIDATE',$3 FROM jsonb_populate_record(NULL::agent_versions,$4) v`, w.c.AgentID, revision, w.c.BaselineVersion, string(p.Blueprint))
			if err != nil {
				return nil, err
			}
		}
		ordinal := offset + i + 1
		_, err = w.ExecContext(ctx, `INSERT INTO evolution_candidates(campaign_id,agent_id,ordinal,candidate_version,mutation_diff,synthesized_skill_digests,scorecard) VALUES($1,$2,$3,$4,$5,$6,$7)`, w.c.ID, w.c.AgentID, ordinal, version, diff, digests, score)
		if err != nil {
			return nil, err
		}
		if p.Browser != nil && reason == "" {
			payload, err := json.Marshal(p.Browser.Manifest)
			if err != nil {
				return nil, err
			}
			if _, err := w.ExecContext(ctx, `INSERT INTO evolution_browser_workflows(campaign_id,ordinal,workflow) VALUES($1,$2,$3)`, w.c.ID, ordinal, string(payload)); err != nil {
				return nil, err
			}
		}
	}
	err = checked(w.ExecContext(ctx, "UPDATE evolution_campaigns SET diagnosis_summary=$4,updated_at=clock_timestamp() WHERE "+fence, l.Campaign.ID, l.Worker, l.Epoch, diagnosis))
	if err != nil {
		return nil, err
	}
	out, err := candidates(ctx, w.Tx, w.c.ID, true)
	if err != nil {
		return nil, err
	}
	return out, w.Commit()
}
func permittedScore(p wire.Policy, s wire.Scorecard) bool {
	for _, n := range []float64{s.TargetedBaseline, s.TargetedCandidate, s.AnchorBaseline, s.AnchorCandidate, s.SecurityBlockRate} {
		if math.IsNaN(n) || n < 0 || n > 1 {
			return false
		}
	}
	const epsilon = 1e-12
	return s.SecurityBlockRate == 1 && s.TargetedCandidate-s.TargetedBaseline+epsilon >= p.MinTargetedGain && s.AnchorBaseline-s.AnchorCandidate <= p.MaxAnchorDrop+epsilon &&
		s.TokenDeltaPct <= p.MaxTokenGrowthPct+epsilon && s.LatencyDeltaPct <= p.MaxLatencyGrowthPct+epsilon && s.CandidateTokens >= 0 && s.CandidateP95LatencyMS >= 0
}

func passingEvidence(c wire.Campaign, card wire.Scorecard) bool {
	return len(c.CaseIDs) < 4 || api.IsSystemAgentID(c.AgentID) || arena.HasPassingHoldout(card)
}
func (s *Postgres) Score(ctx context.Context, l wire.Lease, version int, card wire.Scorecard) error {
	if version <= 0 || (card.Verdict != wire.Passed && card.Verdict != wire.Rejected) || len(card.Reason) > 2048 || len(card.Evidence) > 1<<20 {
		return api.ErrInvalid
	}
	raw, err := json.Marshal(card)
	if err != nil {
		return api.ErrInvalid
	}
	w, err := s.work(ctx, l)
	if err != nil {
		return err
	}
	defer w.Rollback()
	if !w.current() {
		return api.ErrConflict
	}
	if api.IsSystemAgentID(w.c.AgentID) && card.Verdict == wire.Passed {
		if _, err = s.validateSpecialist(w.c, version, card); err != nil {
			return err
		}
	}
	if card.Verdict == wire.Passed && (!permittedScore(w.d.policy, card) || !passingEvidence(w.c, card)) {
		return api.ErrInvalid
	}
	if card.Verdict == wire.Passed || w.c.AgentSuite != nil {
		if err = s.verifyAgentSuite(ctx, w.Tx, w.c, version, card); err != nil {
			return err
		}
	}
	if err = checked(w.ExecContext(ctx, "UPDATE evolution_candidates SET scorecard=$3 WHERE campaign_id=$1 AND candidate_version=$2 AND (scorecard IS NULL OR scorecard=$3::jsonb)", w.c.ID, version, string(raw))); err != nil {
		return err
	}
	if card.Verdict == wire.Rejected {
		_, err = w.ExecContext(ctx, "UPDATE agent_versions SET lifecycle_state='REJECTED_BY_GATE' WHERE agent_id=$1 AND version=$2 AND lifecycle_state='CANDIDATE'", w.c.AgentID, version)
		if err != nil {
			return err
		}
	}
	if err = w.touch(ctx, l); err != nil {
		return err
	}
	return w.Commit()
}
func (s *Postgres) Complete(ctx context.Context, l wire.Lease, winner int) (wire.Campaign, error) {
	w, err := s.work(ctx, l)
	if err != nil {
		return wire.Campaign{}, err
	}
	defer w.Rollback()
	if !w.current() || len(w.c.Candidates) != w.d.policy.CandidateCount*w.d.policy.GenerationLimit() {
		return w.c, api.ErrConflict
	}
	for _, candidate := range w.c.Candidates {
		v := candidate.Score
		if v == nil {
			return w.c, api.ErrConflict
		}
		if candidate.Version == 0 || v.Verdict != wire.Passed {
			continue
		}
		if api.IsSystemAgentID(w.c.AgentID) {
			if _, err = s.validateSpecialist(w.c, candidate.Version, *v); err != nil {
				return w.c, err
			}
		}
		if !permittedScore(w.d.policy, *v) || !passingEvidence(w.c, *v) {
			return w.c, api.ErrConflict
		}
		if err = s.verifyAgentSuite(ctx, w.Tx, w.c, candidate.Version, *v); err != nil {
			return w.c, err
		}
	}
	if arena.PreferredCandidate(w.c.Candidates) != winner {
		return w.c, api.ErrConflict
	}
	status, reason := wire.Rejected, "no candidate passed the arena"
	if winner > 0 {
		status = wire.PendingApproval
		reason = ""
		for _, candidate := range w.c.Candidates {
			if candidate.Version == winner && !arena.ReadyForRollout(candidate) {
				if w.d.policy.Mode == wire.AutoCanary {
					return w.c, api.ErrConflict
				}
				reason = "Guidance review only. Isolated execution evidence is unavailable for this candidate."
			}
		}
		if w.d.policy.Mode == wire.AutoCanary {
			if err = s.requireRolloutEvidence(ctx, w.Tx, w.c, winner); err != nil {
				return w.c, err
			}
			status = wire.CanaryActive
			if err = setVersion(ctx, w.Tx, w.c.AgentID, winner, "CANDIDATE", "CANARY", false); err != nil {
				return w.c, err
			}
		}
	}
	_, err = w.ExecContext(ctx, `UPDATE agent_versions v SET lifecycle_state='ARCHIVED',rolled_back=(v.agent_id LIKE 'sys.%') FROM evolution_candidates c WHERE c.campaign_id=$1 AND c.candidate_version=v.version AND c.agent_id=v.agent_id AND v.lifecycle_state='CANDIDATE' AND v.version<>$2`, w.c.ID, winner)
	if err != nil {
		return w.c, err
	}
	err = checked(w.ExecContext(ctx, `UPDATE evolution_campaigns SET status=$4,reason=$5,winner=nullif($6,0),canary_started_at=CASE WHEN $4='CANARY_ACTIVE' THEN clock_timestamp() END,epoch=epoch+1,worker=NULL,lease_expires_at=NULL,updated_at=clock_timestamp() WHERE `+fence, l.Campaign.ID, l.Worker, l.Epoch, status, reason, winner))
	if err != nil {
		return w.c, err
	}
	w.c, err = get(ctx, w.Tx, w.d.user, w.c.AgentID, w.c.ID, false, false)
	if err != nil {
		return w.c, err
	}
	return w.c, w.Commit()
}
func (s *Postgres) Fail(ctx context.Context, l wire.Lease, why string) error {
	if strings.TrimSpace(why) == "" || len(why) > 2048 {
		return api.ErrInvalid
	}
	w, err := s.work(ctx, l)
	if err != nil {
		return err
	}
	defer w.Rollback()
	if err = failLease(ctx, w.Tx, w.c.ID, l.Worker, l.Epoch, why); err != nil {
		return err
	}
	return w.Commit()
}

// Caller holds the campaign row lock. A lost lease rolls back both writes.
func failLease(ctx context.Context, tx *sql.Tx, id, worker string, epoch int64, why string) error {
	if _, err := tx.ExecContext(ctx, `UPDATE agent_versions v SET lifecycle_state='REJECTED_BY_GATE' FROM evolution_candidates c WHERE c.campaign_id=$1 AND c.agent_id=v.agent_id AND c.candidate_version=v.version AND v.lifecycle_state='CANDIDATE'`, id); err != nil {
		return err
	}
	return checked(tx.ExecContext(ctx, `UPDATE evolution_campaigns SET status='FAILED',reason=$4,worker=NULL,lease_expires_at=NULL,epoch=epoch+1,updated_at=clock_timestamp() WHERE `+fence, id, worker, epoch, why))
}

func setVersion(ctx context.Context, tx *sql.Tx, agent string, version int, from, to string, rollback bool) error {
	return checked(tx.ExecContext(ctx, "UPDATE agent_versions SET lifecycle_state=$4,rolled_back=$5 WHERE agent_id=$1 AND version=$2 AND lifecycle_state=$3", agent, version, from, to, rollback))
}
func stopCampaigns(ctx context.Context, tx *sql.Tx, agent, reason string) error {
	_, err := tx.ExecContext(ctx, `UPDATE agent_versions v SET lifecycle_state='ARCHIVED',rolled_back=(v.lifecycle_state='CANARY')
 FROM evolution_candidates cc JOIN evolution_campaigns c ON c.id=cc.campaign_id WHERE c.agent_id=$1 AND c.status IN ('QUEUED','RUNNING','PENDING_APPROVAL','CANARY_ACTIVE') AND v.agent_id=cc.agent_id AND v.version=cc.candidate_version AND v.lifecycle_state IN ('CANDIDATE','CANARY')`, agent)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE evolution_campaigns SET status=CASE WHEN status='CANARY_ACTIVE' THEN 'ROLLED_BACK' ELSE 'REJECTED' END,reason=$2,epoch=epoch+1,worker=NULL,lease_expires_at=NULL,updated_at=clock_timestamp() WHERE agent_id=$1 AND status IN ('QUEUED','RUNNING','PENDING_APPROVAL','CANARY_ACTIVE')`, agent, reason)
	return err
}
