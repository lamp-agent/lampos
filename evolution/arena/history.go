package arena

import (
	"encoding/json"
	"math"

	evo "github.com/lamp-agent/lampos/api/evolution"
)

// HistoricalMeasurements reads frozen receipts without running a grader or
// reconstructing a prompt. Holdout rows never enter synthesis or ranking.
func HistoricalMeasurements(q evo.ArenaRequest, raw json.RawMessage, row *evo.CandidateHistory) {
	var ev evidence
	if row.Version <= q.BaselineVersion || row.Version != q.CandidateVersion ||
		json.Unmarshal(raw, &ev) != nil {
		return
	}
	if s := ev.AgentSuite; s != nil {
		if s.Campaign != q.CampaignID || s.Agent != q.AgentID || s.Baseline != q.BaselineVersion || s.Candidate != q.CandidateVersion {
			return
		}
	} else if ev.Subject == "" || ev.Subject != subjectDigest(q) {
		return
	}
	row.Training = measuredPairSummary(ev.Targeted, false)
	row.Anchor = measuredPairSummary(ev.Anchor, false)
	if ev.Holdout != nil {
		row.Holdout = measuredPairSummary(*ev.Holdout, ev.HoldoutGroups < 2 || ev.HoldoutGroups > ev.Holdout.Baseline.Trials/trials)
	}
}

func measuredPairSummary(pair comparison, suppress bool) *evo.HistoryPair {
	b, c := pair.Baseline, pair.Candidate
	if b.Dataset == "" || b.Dataset != c.Dataset || b.Run == "" || c.Run == "" || b.Trials != c.Trials ||
		b.K != trials || b.K != c.K || b.Trials <= 0 || b.Trials%b.K != 0 {
		return nil
	}
	summary := &evo.HistoryPair{Cases: b.Trials / b.K, K: b.K}
	arm := func(r receipt) *evo.HistoryArm {
		passed := r.PassAll * float64(summary.Cases)
		if r.PassAll < 0 || r.PassAll > 1 || math.Abs(math.Round(passed)-passed) > 1e-8 || r.Tokens < 0 || r.LatencyMS <= 0 {
			return nil
		}
		return &evo.HistoryArm{Passed: int(math.Round(passed)), Tokens: r.Tokens, P95MS: r.LatencyMS}
	}
	left, right := arm(b), arm(c)
	if left == nil || right == nil {
		return nil
	}
	if !suppress {
		summary.Baseline, summary.Candidate = left, right
	}
	return summary
}
