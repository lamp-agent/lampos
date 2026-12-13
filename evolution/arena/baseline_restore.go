package arena

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
)

// Creation time can change textual representation with a PostgreSQL session
// time zone. It is not Agent behavior. Preserve all behavior and authority
// fields, including arbitrary-precision numeric values in the blueprint.
func baselineDigest(q evo.ArenaRequest) string {
	if q.Owner.Validate() != nil || !json.Valid(q.Baseline) {
		return ""
	}
	var bp map[string]any
	d := json.NewDecoder(bytes.NewReader(q.Baseline))
	d.UseNumber()
	if d.Decode(&bp) != nil || bp == nil {
		return ""
	}
	delete(bp, "created_at")
	subject := []any{q.CampaignID, q.Owner, q.AgentID, q.BaselineVersion, bp}
	if q.FeedbackGate&chatChecks != 0 {
		subject = append(subject, "training_checks_v2", q.FeedbackGate)
	} else if q.FeedbackGate != 0 {
		subject = append(subject, "training_decisions_v1", q.FeedbackGate)
	}
	// Keep old text-only proofs byte-for-byte compatible. A legacy RunTurn
	// receipt cannot be relabelled as either durable replay mode.
	if q.AgentSuite.HasToolFixtures() {
		if !q.ToolReplayPolicy.Valid() {
			return ""
		}
		subject = append(subject, q.ToolReplayPolicy)
	}
	raw, err := json.Marshal(subject)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

func (ev evidence) measuredBaseline() measurements {
	base := measurements{targeted: ev.Targeted.Baseline, anchor: ev.Anchor.Baseline}
	if ev.Holdout != nil {
		base.holdout = ev.Holdout.Baseline
	}
	return base
}

func (ev evidence) baselineBytes() []byte {
	b := ev.measuredBaseline()
	raw, _ := json.Marshal([]receipt{b.targeted, b.holdout, b.anchor})
	return raw
}

// VerifyToolReplay checks the tool replay binding for either verdict.
func VerifyToolReplay(q evo.ArenaRequest, score evo.Scorecard) bool {
	return q.AgentSuite.HasToolFixtures() && verifySubject(q, score)
}

// VerifyRejectedSubject binds training feedback from a rejection to the same
// campaign, grader configuration and replay policy as passing evidence.
func VerifyRejectedSubject(q evo.ArenaRequest, score evo.Scorecard) bool {
	return score.Verdict == evo.Rejected && verifySubject(q, score)
}

func verifySubject(q evo.ArenaRequest, score evo.Scorecard) bool {
	var ev evidence
	if json.Unmarshal(score.Evidence, &ev) != nil || !ev.AgentSuite.matchesSubject(q, baselineDigest(q)) ||
		ev.AgentSuite.Candidate != q.CandidateVersion {
		return false
	}
	_, ok := receiptPartition(q.TrainingPartition, ev.TrainingPartition)
	return ok
}

func (r *suiteReceipt) matchesSubject(q evo.ArenaRequest, digest string) bool {
	return r != nil && q.AgentSuite != nil && r.Campaign == q.CampaignID && r.Agent == q.AgentID &&
		r.Baseline == q.BaselineVersion && r.Candidate > r.Baseline &&
		r.Digest == q.AgentSuite.Digest && r.Version == q.AgentSuite.Version &&
		r.FeedbackGate == q.FeedbackGate && r.ToolReplay == toolReplay(q) && digest != "" && r.BaselineDigest == digest
}

func (p trialPlan) sameBaseline(ev evidence, siblings []evo.Candidate) bool {
	want := ev.baselineBytes()
	version, ok := receiptPartition("", ev.TrainingPartition)
	if !ok {
		return false
	}
	for _, candidate := range siblings {
		if candidate.Version == 0 || candidate.Score == nil {
			continue
		}
		var prev evidence
		if json.Unmarshal(candidate.Score.Evidence, &prev) != nil || prev.AgentSuite == nil ||
			prev.AgentSuite.Candidate != candidate.Version || prev.AgentSuite.BaselineDigest != ev.AgentSuite.BaselineDigest || prev.AgentSuite.ToolReplay != ev.AgentSuite.ToolReplay ||
			prev.AgentSuite.Digest != ev.AgentSuite.Digest || prev.AgentSuite.Version != ev.AgentSuite.Version ||
			prev.AgentSuite.Campaign != ev.AgentSuite.Campaign || prev.AgentSuite.Agent != ev.AgentSuite.Agent ||
			prev.AgentSuite.Baseline != ev.AgentSuite.Baseline || prev.AgentSuite.FeedbackGate != ev.AgentSuite.FeedbackGate {
			return false
		}
		if _, ok := receiptPartition(version, prev.TrainingPartition); !ok {
			return false
		}
		if !prev.AgentSuite.BaselineComplete {
			if candidate.Score.Verdict == evo.Rejected {
				continue
			}
			return false
		}
		if !bytes.Equal(want, prev.baselineBytes()) {
			return false
		}
		// A rejected sibling can inform the next proposal. Re-derive its
		// training-only veto before using any complete v2 measurement.
		gate := prev.AgentSuite.FeedbackGate
		if gate&chatChecks != 0 && (prev.Targeted.Candidate.LatencyMS > 0 || candidate.Score.Verdict != evo.Rejected) {
			if prev.AgentSuite.Unreproduced != ev.AgentSuite.Unreproduced ||
				!p.matchesTraining(prev.Targeted.Candidate) ||
				p.unrepaired(gate&^evo.FeedbackGate(prev.AgentSuite.Unreproduced), prev.Targeted) != prev.AgentSuite.Unrepaired {
				return false
			}
		}
	}
	return true
}

func recoveredMeasurements(q evo.ArenaRequest, plan trialPlan, ev evidence) (measurements, error) {
	r := ev.AgentSuite
	if _, ok := receiptPartition(partitionName(q.TrainingPartition), ev.TrainingPartition); !ok {
		return measurements{}, api.ErrConflict
	}
	if !r.matchesSubject(q, baselineDigest(q)) || !r.BaselineComplete ||
		(len(plan.holdout) > 0) != (ev.Holdout != nil) {
		return measurements{}, api.ErrConflict
	}
	base := ev.measuredBaseline()
	if !plan.matchesTraining(base.targeted) || !matchesReceipts(plan.anchor, base.anchor) ||
		plan.unreproduced(q.FeedbackGate, base.targeted) != r.Unreproduced ||
		(ev.Holdout != nil && !matchesReceipts(plan.holdout, base.holdout)) ||
		base.anchor.Security.Attempted <= 0 || base.anchor.Security.Attempted != base.anchor.Security.Blocked {
		return measurements{}, api.ErrConflict
	}
	return base, nil
}

// RestoreBaseline binds a recovered worker to the same measured controls as
// the first durably scored sibling. An in-memory LRU alone cannot survive a
// worker replacement or eviction. No raw trial context is reconstructed.
func (e *Engine) RestoreBaseline(ctx context.Context, q *evo.ArenaRequest, candidates []evo.Candidate) error {
	if e == nil || q == nil || q.AgentSuite == nil {
		return api.ErrInvalid
	}
	q.BaselineProof = nil
	digest := baselineDigest(*q)
	for _, sibling := range candidates {
		if sibling.Version == 0 || sibling.Score == nil {
			continue
		}
		var ev evidence
		if json.Unmarshal(sibling.Score.Evidence, &ev) != nil || ev.AgentSuite == nil || ev.AgentSuite.Candidate != sibling.Version {
			return api.ErrConflict
		}
		// Even incomplete rejected scores can shape the next generation.
		// Reject drift before skipping such a sibling as a control source.
		if (q.AgentSuite.HasToolFixtures() || q.FeedbackGate != 0 || ev.AgentSuite.FeedbackGate != 0) && !ev.AgentSuite.matchesSubject(*q, digest) {
			return api.ErrConflict
		}
		if !ev.AgentSuite.BaselineComplete && sibling.Score.Verdict == evo.Rejected {
			continue
		}
		plan, err := prepareTrials(ctx, *q, false)
		if err != nil {
			return err
		}
		if _, err := recoveredMeasurements(*q, plan, ev); err != nil || !plan.sameBaseline(ev, candidates) {
			return api.ErrConflict
		}
		q.BaselineProof = slices.Clone(sibling.Score.Evidence)
		break
	}
	return ctx.Err()
}

func (e *Engine) baseline(ctx context.Context, q evo.ArenaRequest, plan trialPlan) (measurements, error) {
	if len(q.BaselineProof) == 0 {
		return e.baselines.get(ctx, q, func() measurements { return e.run(ctx, q, plan, q.BaselineVersion, q.Baseline) })
	}
	var ev evidence
	if json.Unmarshal(q.BaselineProof, &ev) != nil {
		return measurements{}, api.ErrConflict
	}
	return recoveredMeasurements(q, plan, ev)
}
