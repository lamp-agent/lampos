// Package pipeline coordinates offline evolution campaigns under renewable
// database leases. Each expensive stage starts from the last durable receipt.
package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/evolution/arena"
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

type trainingArena interface {
	TrainingFailures(context.Context, wire.ArenaRequest) ([]json.RawMessage, error)
}

type baselineRestorer interface {
	RestoreBaseline(context.Context, *wire.ArenaRequest, []wire.Candidate) error
}

type BrowserCompiler interface {
	Propose(context.Context, wire.Lease) ([]wire.Proposal, error)
}

type Worker struct {
	// Paused is checked before a claim and between durably recorded stages.
	// A paused campaign keeps its checkpoints for the next eligible lease.
	Paused           func() bool
	Store            wire.Store
	ToolReplayPolicy wire.ToolReplayPolicy
	Miner            Miner
	Mutator          Mutator
	Arena            Arena
	Specialists      interface {
		Miner
		Arena
	}
	Browser BrowserCompiler
	// VerifyTransform is provided only by the isolated execution host.
	VerifyTransform func(context.Context, arena.ExecutionTarget) error
	ID              string
	LeaseTTL        time.Duration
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
	if (l.AgentSuite == nil) != (c.AgentSuite == nil) || (l.AgentSuite != nil &&
		(system || l.AgentSuite.Validate() != nil || l.AgentSuite.Digest != c.AgentSuite.Digest || l.AgentSuite.Version != c.AgentSuite.Version || len(l.AgentSuite.Cases) != c.AgentSuite.CaseCount)) {
		return w.fail(ctx, l, "invalid_agent_suite", api.ErrConflict)
	}
	if l.AgentSuite != nil && !arena.DeclaresFixtureTools(l.AgentSuite.Cases, l.Baseline) {
		return w.fail(ctx, l, "tool_configuration_invalid", api.ErrConflict)
	}
	if system {
		if w.Specialists == nil {
			return w.fail(ctx, l, "missing_specialist_gate", api.ErrForbidden)
		}
		evidenceSource, evaluator = w.Specialists, w.Specialists
	}
	request := wire.ArenaRequest{CampaignID: c.ID, Owner: l.Owner, AgentID: c.AgentID, BaselineVersion: c.BaselineVersion,
		Baseline: l.Baseline, Generated: l.Generated, Policy: p, AgentSuite: l.AgentSuite, FeedbackGate: c.FeedbackGate}
	if l.AgentSuite.HasToolFixtures() {
		if !w.ToolReplayPolicy.Valid() {
			return w.fail(ctx, l, "tool_replay_not_configured", api.ErrConflict)
		}
		request.ToolReplayPolicy = w.ToolReplayPolicy
	}
	// Before the first proposal no observations have been committed. From
	// then on, never mix measurements or training feedback across policies.
	if len(c.Candidates) != 0 || c.ToolReplayPolicy != "" {
		if c.ToolReplayPolicy != request.ToolReplayPolicy {
			return w.fail(ctx, l, "tool_replay_policy_changed", api.ErrConflict)
		}
	}
	l.Campaign.ToolReplayPolicy = request.ToolReplayPolicy
	// Unmarked campaigns keep their original comparison. For a marked
	// campaign accept only the complete mask for its pinned generation.
	if !wire.ValidBusinessFeedbackReasons(c.BusinessFeedbackCount, c.BusinessFeedbackReasons) ||
		!c.FeedbackGate.MatchesFeedback(c.BusinessFeedbackReasons) ||
		c.BusinessFeedbackCount > 0 && (l.AgentSuite == nil || arena.DiagnosticOnly(request) || system) {
		return w.fail(ctx, l, "invalid_business_feedback", api.ErrConflict)
	}
	// An unmarked proposal was synthesized against the historical assignment.
	// Only a first generation can pin a new partition in SaveProposals.
	if !system {
		if c.TrainingPartition != "" && c.TrainingPartition != arena.ConversationPartition {
			return w.fail(ctx, l, "unknown_training_partition", api.ErrConflict)
		}
		if c.TrainingPartition == "" && len(c.Candidates) > 0 {
			request.TrainingPartition = arena.LegacyPartition
		} else {
			l.Campaign.TrainingPartition = arena.ConversationPartition
			request.TrainingPartition = arena.ConversationPartition
		}
	}
	if arena.DiagnosticOnly(request) {
		return w.diagnoseSuite(ctx, l, request)
	}
	cases, friction, err := w.targetCases(ctx, l, evidenceSource)
	if err != nil {
		return err
	}
	request.Cases = cases
	inputs, trainingRows, err := trainingInputs(request, system)
	if err != nil {
		return w.fail(ctx, l, "invalid_target_case", err)
	}
	hasHoldout := len(trainingRows) < len(cases) || (l.AgentSuite != nil && len(l.AgentSuite.Cases) >= 2)
	var samples *trainingSamples
	l.Campaign.Policy = p
	candidates := slices.Clone(c.Candidates)
	// Scores committed after a takeover must reach the next generation.
	l.Campaign.Candidates = candidates
	if len(candidates)%p.CandidateCount != 0 || len(candidates) > p.CandidateCount*p.GenerationLimit() {
		return w.fail(ctx, l, "invalid_candidate_generation_count", api.ErrConflict)
	}
	restore, _ := evaluator.(baselineRestorer)
	pinBaseline := func() error {
		if restore == nil || l.AgentSuite == nil || len(candidates) == 0 || len(request.BaselineProof) > 0 {
			return nil
		}
		if err := restore.RestoreBaseline(ctx, &request, candidates); err != nil {
			return w.fail(ctx, l, "invalid_agent_suite_baseline", err)
		}
		return nil
	}
	if err := pinBaseline(); err != nil {
		return err
	}
	for generation := 0; generation < p.GenerationLimit(); generation++ {
		start, end := generation*p.CandidateCount, (generation+1)*p.CandidateCount
		if len(candidates) == start {
			if w.paused() {
				return nil
			}
			if samples == nil {
				samples, err = w.trainingSamples(ctx, l, evaluator, request, inputs)
				if err != nil {
					if gap, ok := err.(arena.FeedbackGap); ok {
						store, ok := w.Store.(interface {
							RecordFeedbackGap(context.Context, wire.Lease, wire.FeedbackGate) error
						})
						if !ok {
							return w.fail(ctx, l, "briefing_diagnosis_unavailable", api.ErrConflict)
						}
						return store.RecordFeedbackGap(ctx, l, wire.FeedbackGate(gap))
					}
					return err
				}
			}
			candidates, err = w.propose(ctx, l, generation, samples, trainingRows, friction)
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
			fresh := candidate.Score == nil
			if fresh && w.paused() {
				return nil
			}
			if err := w.scoreCandidate(ctx, l, evaluator, request, candidate, hasHoldout); err != nil {
				return err
			}
			// Keep a committed control arm even if a long campaign outlives
			// its process-local baseline cache entry.
			if fresh && i+1 < p.CandidateCount*p.GenerationLimit() {
				if err := pinBaseline(); err != nil {
					return err
				}
			}
		}
	}
	_, err = w.Store.Complete(ctx, l, arena.PreferredCandidate(candidates))
	return err
}

func (w Worker) scoreCandidate(ctx context.Context, l wire.Lease, evaluator Arena, q wire.ArenaRequest, candidate *wire.Candidate, hasHoldout bool) error {
	q.CandidateVersion, q.Candidate = candidate.Version, candidate.Blueprint
	admissible := func(s wire.Scorecard) bool {
		return eligible(s, q.Policy) && (!hasHoldout || arena.HasPassingHoldout(s)) &&
			(q.AgentSuite == nil || arena.VerifyAgentSuite(ctx, q, s, l.Campaign.Candidates...))
	}
	if s := candidate.Score; s != nil {
		if s.Verdict != wire.Rejected && (s.Verdict != wire.Passed || !admissible(*s)) {
			return w.fail(ctx, l, "stored_score_outside_policy", api.ErrConflict)
		}
		return nil
	}
	score, err := evaluator.Evaluate(ctx, q)
	if err != nil {
		return w.fail(ctx, l, "arena_unavailable", err)
	}
	if score.Verdict == wire.Passed && !admissible(score) {
		score.Verdict, score.Reason = wire.Rejected, "gate_evidence_outside_policy"
	}
	if score.Verdict != wire.Passed && score.Verdict != wire.Rejected {
		return w.fail(ctx, l, "invalid_arena_verdict", api.ErrInvalid)
	}
	if !api.IsSystemAgentID(q.AgentID) {
		if err := arena.CheckExecution(ctx, *candidate, q.Cases, q.Policy.Mode == wire.AutoCanary, w.VerifyTransform, &score); err != nil {
			return err
		}
	}
	if err = w.Store.Score(ctx, l, candidate.Version, score); err != nil {
		return err
	}
	candidate.Score = &score
	return nil
}

func trainingInputs(request wire.ArenaRequest, system bool) (inputs []trainingExample, trainingRows []json.RawMessage, err error) {
	cases := request.Cases
	parsed := make([]eval.Case, 0, len(cases))
	seen := make(map[string]bool, len(cases))
	for _, raw := range cases {
		var recorded eval.Case
		if json.Unmarshal(raw, &recorded) != nil || len(recorded.Input) == 0 || (!system && len(recorded.Expected) == 0) || recorded.ID == "" || seen[recorded.ID] {
			return nil, nil, api.ErrInvalid
		}
		if !system {
			// Creator fixtures must never use the personal input path, even
			// for a small set which would otherwise retain adjacent history.
			var input struct {
				Fixtures          json.RawMessage `json:"tool_fixtures"`
				OfferTools        json.RawMessage `json:"offer_tools"`
				ExpectNoToolCalls json.RawMessage `json:"expect_no_tool_calls"`
				CaptureTurns      json.RawMessage `json:"capture_turns"`
				TurnChecks        json.RawMessage `json:"turn_checks"`
				JSONSchema        json.RawMessage `json:"json_schema"`
				StateCheck        json.RawMessage `json:"state_check"`
				EventPayload      json.RawMessage `json:"event_payload"`
				SyntheticEvent    json.RawMessage `json:"synthetic_event"`
				EventDecision     json.RawMessage `json:"event_decision"`
				ExpectSuppressed  json.RawMessage `json:"expect_suppressed"`
			}
			if json.Unmarshal(recorded.Input, &input) != nil || input.Fixtures != nil || input.OfferTools != nil || input.ExpectNoToolCalls != nil ||
				input.CaptureTurns != nil || input.TurnChecks != nil || input.JSONSchema != nil || input.StateCheck != nil ||
				input.EventPayload != nil || input.SyntheticEvent != nil || input.EventDecision != nil || input.ExpectSuppressed != nil {
				return nil, nil, api.ErrInvalid
			}
			// A schema-only creator case has no marker in the Agent input.
			// Reject it before its prompt can be mistaken for personal evidence.
			if recorded.Grader == "trajectory" {
				var expected struct {
					Invariants struct {
						JSONSchema   json.RawMessage `json:"json_schema"`
						FixtureCalls json.RawMessage `json:"fixture_calls"`
						StateCheck   json.RawMessage `json:"state_check"`
					} `json:"invariants"`
				}
				if json.Unmarshal(recorded.Expected, &expected) != nil || expected.Invariants.JSONSchema != nil ||
					expected.Invariants.FixtureCalls != nil || expected.Invariants.StateCheck != nil {
					return nil, nil, api.ErrInvalid
				}
			}
		}
		parsed = append(parsed, recorded)
		seen[recorded.ID] = true
	}
	var holdout []eval.Case
	if !system {
		parsed, holdout, err = arena.SplitPersonal(parsed, request.TrainingPartition)
		if err != nil {
			return nil, nil, err
		}
	}
	for _, c := range parsed {
		if len(holdout) > 0 || request.AgentSuite != nil {
			// Recent turns may include a neighboring held-out episode from the
			// same session. The Architect sees only this training observation.
			var sample observation
			if json.Unmarshal(c.Input, &sample) != nil || strings.TrimSpace(sample.Prompt) == "" {
				return nil, nil, api.ErrInvalid
			}
			c.Input, _ = json.Marshal(sample)
		}
		inputs = append(inputs, trainingExample{id: c.ID, input: c.Input})
		// The browser compiler joins a fresh, authorized episode by ID.
		// It has no use for grader labels or the surrounding chat transcript.
		ref, _ := json.Marshal(map[string]string{"id": c.ID})
		trainingRows = append(trainingRows, ref)
	}
	return inputs, trainingRows, nil
}

func (w Worker) propose(ctx context.Context, l wire.Lease, generation int, samples *trainingSamples, trainingRows []json.RawMessage, friction map[string]int) ([]wire.Candidate, error) {
	c := l.Campaign
	p := c.Policy
	var workflows []wire.Proposal
	if generation == 0 && w.Browser != nil && slices.Contains(p.AllowedTargets, wire.SkillCrystallization) && (friction[wire.BrowserWorkflowReady]+friction[wire.CrystallizedSkillDrift] > 0) {
		browserLease := personalEvidence(l)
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
			Generated:             l.Generated,
			BusinessFeedbackCount: c.BusinessFeedbackCount, BusinessFeedbackReasons: maps.Clone(c.BusinessFeedbackReasons),
			Policy: p, Inputs: samples.inputs, Friction: friction, Rejections: staticRejections(l.Rejections), ParetoFeedback: feedback,
			Generation: generation + 1, Iteration: iterationFeedback(c.Candidates, samples.ids),
		})
		if err != nil {
			return nil, w.fail(ctx, l, "architect_failed", err)
		}
	}
	proposed.Proposals = append(workflows, proposed.Proposals...)
	if len(proposed.Proposals) != p.CandidateCount {
		return nil, w.fail(ctx, l, "invalid_candidate_count", api.ErrInvalid)
	}
	rejectDuplicates(l, proposed.Proposals)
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
