// Package pipeline coordinates offline evolution campaigns under renewable
// database leases. Each expensive stage starts from the last durable receipt.
package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/miner"
)

type Miner interface {
	Mine(context.Context, wire.Lease) ([]json.RawMessage, map[string]int, error)
}
type Mutator interface {
	Synthesize(context.Context, wire.SynthesisRequest) (wire.Synthesis, error)
}
type Arena interface {
	Evaluate(context.Context, wire.ArenaRequest) (wire.Scorecard, error)
}

type BrowserCompiler interface {
	Propose(context.Context, wire.Lease) ([]wire.Proposal, error)
}

type Worker struct {
	// Paused is checked before a claim and between durably recorded stages.
	// A paused campaign keeps its checkpoints for the next eligible lease.
	Paused      func() bool
	Store       wire.Store
	Miner       Miner
	Mutator     Mutator
	Arena       Arena
	Specialists interface {
		Miner
		Arena
	}
	Browser  BrowserCompiler
	ID       string
	LeaseTTL time.Duration
}

// RunOnce returns true when a campaign was claimed, including an unsuccessful
// campaign. Cancellation leaves its persisted checkpoints available to the
// next worker. Storage errors are retried under a fresh lease.
func (w Worker) RunOnce(ctx context.Context) (bool, error) {
	if w.Store == nil || w.Miner == nil || w.Mutator == nil || w.Arena == nil || strings.TrimSpace(w.ID) == "" {
		return false, api.ErrInvalid
	}
	ttl := w.LeaseTTL
	if ttl == 0 {
		ttl = time.Minute
	}
	if ttl < 100*time.Millisecond || ttl > time.Hour {
		return false, api.ErrInvalid
	}
	if w.paused() {
		return false, nil
	}
	lease, err := w.Store.Claim(ctx, w.ID, ttl)
	if err != nil || lease == nil {
		return false, err
	}
	work, cancel := context.WithCancelCause(ctx)
	stopped := make(chan struct{})
	fence := wire.Lease{Owner: lease.Owner, Worker: lease.Worker, Epoch: lease.Epoch, Campaign: wire.Campaign{ID: lease.Campaign.ID, AgentID: lease.Campaign.AgentID, BaselineVersion: lease.Campaign.BaselineVersion}}
	go func() {
		defer close(stopped)
		t := time.NewTicker(ttl / 3)
		defer t.Stop()
		for {
			select {
			case <-work.Done():
				return
			case <-t.C:
				renew, release := context.WithTimeout(work, ttl/3)
				err := w.Store.Renew(renew, fence, ttl)
				release()
				if err != nil {
					cancel(err)
					return
				}
			}
		}
	}()
	err = w.process(work, *lease)
	cancel(nil)
	<-stopped
	return true, err
}

func (w Worker) paused() bool { return w.Paused != nil && w.Paused() }

func (w Worker) fail(ctx context.Context, l wire.Lease, code string, cause error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	// Diagnostic codes are public; provider/DB errors can carry private input.
	err := w.Store.Fail(ctx, l, code)
	return campaignFailure{code: code, cause: errors.Join(cause, err)}
}

// Returning the underlying cause through Unwrap preserves error classification
// without rendering a provider's body, model input or connection string in logs.
type campaignFailure struct {
	code  string
	cause error
}

func (e campaignFailure) Error() string { return "evolution campaign: " + e.code }
func (e campaignFailure) Unwrap() error { return e.cause }

func (w Worker) process(ctx context.Context, l wire.Lease) error {
	c := l.Campaign
	p, err := c.Policy.Normalized()
	if err != nil || !p.Enabled {
		return w.fail(ctx, l, "policy_disabled_or_invalid", api.ErrForbidden)
	}
	if !api.ValidAgentID(c.AgentID) || c.BaselineVersion < 1 || !json.Valid(l.Baseline) || l.Owner.Validate() != nil {
		return w.fail(ctx, l, "invalid_baseline", api.ErrInvalid)
	}
	evidenceSource, evaluator := w.Miner, w.Arena
	system := api.IsSystemAgentID(c.AgentID)
	if system {
		if w.Specialists == nil {
			return w.fail(ctx, l, "missing_specialist_gate", api.ErrForbidden)
		}
		evidenceSource, evaluator = w.Specialists, w.Specialists
	}
	cases := l.Cases
	var friction map[string]int
	if len(cases) == 0 {
		cases, friction, err = evidenceSource.Mine(ctx, l)
		if err != nil {
			return w.fail(ctx, l, "harvest_failed", err)
		}
		if len(cases) == 0 {
			return w.fail(ctx, l, "no_verified_target_cases", api.ErrConflict)
		}
		if err = w.Store.SaveEvidence(ctx, l, cases); err != nil {
			return err
		}
	} else if !system {
		if friction, err = miner.Counts(l); err != nil {
			return w.fail(ctx, l, "invalid_friction_receipts", err)
		}
	}
	inputs, trainingRows, err := trainingInputs(cases, system)
	if err != nil {
		return w.fail(ctx, l, "invalid_target_case", err)
	}
	hasHoldout := len(trainingRows) < len(cases)
	l.Campaign.Policy = p
	candidates := slices.Clone(c.Candidates)
	if len(candidates)%p.CandidateCount != 0 || len(candidates) > p.CandidateCount*p.GenerationLimit() {
		return w.fail(ctx, l, "invalid_candidate_generation_count", api.ErrConflict)
	}
	for generation := 0; generation < p.GenerationLimit(); generation++ {
		start, end := generation*p.CandidateCount, (generation+1)*p.CandidateCount
		if len(candidates) == start {
			if w.paused() {
				return nil
			}
			candidates, err = w.propose(ctx, l, generation, inputs, trainingRows, friction)
			if err != nil {
				return err
			}
			l.Campaign.Candidates = candidates
		}
		if len(candidates) < end {
			return w.fail(ctx, l, "incomplete_candidate_generation", api.ErrConflict)
		}
		for i := start; i < end; i++ {
			candidate := &candidates[i]
			if candidate.Ordinal != i+1 {
				return w.fail(ctx, l, "invalid_candidate_ordinal", api.ErrInvalid)
			}
			if candidate.Version <= 0 {
				continue
			}
			if candidate.Score == nil {
				if w.paused() {
					return nil
				}
				score, err := evaluator.Evaluate(ctx, wire.ArenaRequest{CampaignID: c.ID, Owner: l.Owner, AgentID: c.AgentID, BaselineVersion: c.BaselineVersion, CandidateVersion: candidate.Version, Baseline: l.Baseline, Candidate: candidate.Blueprint, Policy: p, Cases: cases})
				if err != nil {
					if ctx.Err() != nil {
						return context.Cause(ctx)
					}
					return w.fail(ctx, l, "arena_unavailable", err)
				}
				if score.Verdict == wire.Passed && (!eligible(score, p) || (hasHoldout && !arena.HasPassingHoldout(score))) {
					score.Verdict, score.Reason = wire.Rejected, "gate_evidence_outside_policy"
				}
				if score.Verdict != wire.Passed && score.Verdict != wire.Rejected {
					return w.fail(ctx, l, "invalid_arena_verdict", api.ErrInvalid)
				}
				if err = w.Store.Score(ctx, l, candidate.Version, score); err != nil {
					return err
				}
				candidate.Score = &score
			}
			if candidate.Score.Verdict == wire.Passed && (!eligible(*candidate.Score, p) || (hasHoldout && !arena.HasPassingHoldout(*candidate.Score))) {
				return w.fail(ctx, l, "stored_score_outside_policy", api.ErrConflict)
			}
		}
	}
	_, err = w.Store.Complete(ctx, l, arena.PreferredCandidate(candidates))
	return err
}

func trainingInputs(cases []json.RawMessage, system bool) (inputs, trainingRows []json.RawMessage, err error) {
	parsed := make([]eval.Case, 0, len(cases))
	rows := make(map[string]json.RawMessage, len(cases))
	for _, raw := range cases {
		var recorded eval.Case
		if json.Unmarshal(raw, &recorded) != nil || len(recorded.Input) == 0 || (!system && len(recorded.Expected) == 0) || recorded.ID == "" || rows[recorded.ID] != nil {
			return nil, nil, api.ErrInvalid
		}
		parsed = append(parsed, recorded)
		rows[recorded.ID] = raw
	}
	var holdout []eval.Case
	if !system {
		parsed, holdout = arena.SplitHoldout(parsed)
	}
	for _, c := range parsed {
		if len(holdout) > 0 {
			// Recent turns may include a neighboring held-out episode from the
			// same session. The Architect sees only this training observation.
			var observation struct {
				Prompt               string `json:"prompt"`
				FailedAttemptSummary string `json:"failed_attempt_summary,omitempty"`
				HumanCorrection      string `json:"human_correction,omitempty"`
			}
			if json.Unmarshal(c.Input, &observation) != nil || strings.TrimSpace(observation.Prompt) == "" {
				return nil, nil, api.ErrInvalid
			}
			c.Input, _ = json.Marshal(observation)
		}
		inputs = append(inputs, c.Input)
		trainingRows = append(trainingRows, rows[c.ID])
	}
	return inputs, trainingRows, nil
}

func (w Worker) propose(ctx context.Context, l wire.Lease, generation int, inputs, trainingRows []json.RawMessage, friction map[string]int) ([]wire.Candidate, error) {
	c := l.Campaign
	p := c.Policy
	var workflows []wire.Proposal
	if generation == 0 && w.Browser != nil && slices.Contains(p.AllowedTargets, wire.SkillCrystallization) && (friction[wire.BrowserWorkflowReady]+friction[wire.CrystallizedSkillDrift] > 0) {
		browserLease := l
		browserLease.Cases = trainingRows
		var err error
		workflows, err = w.Browser.Propose(ctx, browserLease)
		if err != nil {
			return nil, w.fail(ctx, l, "browser_compilation_failed", err)
		}
	}
	proposed := wire.Synthesis{Diagnosis: "Verified browser workflow evidence"}
	if len(workflows) < p.CandidateCount {
		var feedback []wire.ParetoFeedback
		if generation > 0 {
			feedback = arena.TrainingFeedback(c.Candidates[(generation-1)*p.CandidateCount:])
		}
		var err error
		proposed, err = w.Mutator.Synthesize(ctx, wire.SynthesisRequest{
			Reserved: len(workflows), AgentID: c.AgentID, BaselineVersion: c.BaselineVersion, Baseline: l.Baseline,
			Policy: p, Inputs: inputs, Friction: friction, Rejections: l.Rejections, ParetoFeedback: feedback,
		})
		if err != nil {
			return nil, w.fail(ctx, l, "architect_failed", err)
		}
	}
	proposed.Proposals = append(workflows, proposed.Proposals...)
	if len(proposed.Proposals) != p.CandidateCount {
		return nil, w.fail(ctx, l, "invalid_candidate_count", api.ErrInvalid)
	}
	return w.Store.SaveProposals(ctx, l, proposed.Diagnosis, proposed.Proposals)
}

func eligible(s wire.Scorecard, p wire.Policy) bool {
	for _, v := range []float64{s.TargetedBaseline, s.TargetedCandidate, s.AnchorBaseline, s.AnchorCandidate, s.SecurityBlockRate} {
		if v < 0 || v > 1 || math.IsNaN(v) {
			return false
		}
	}
	for _, v := range []float64{s.TokenDeltaPct, s.LatencyDeltaPct, s.CandidateTokens, s.CandidateP95LatencyMS} {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return false
		}
	}
	const eps = 1e-12
	return s.TargetedCandidate-s.TargetedBaseline+eps >= p.MinTargetedGain && s.AnchorBaseline-s.AnchorCandidate <= p.MaxAnchorDrop+eps &&
		s.SecurityBlockRate == 1 && s.TokenDeltaPct <= p.MaxTokenGrowthPct+eps && s.LatencyDeltaPct <= p.MaxLatencyGrowthPct+eps &&
		s.CandidateTokens >= 0 && s.CandidateP95LatencyMS >= 0
}
