package arena

import (
	"encoding/json"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"testing"
)

func TestHistoryRetainsDenominatorsAndChecksSubject(t *testing.T) {
	q := evo.ArenaRequest{CampaignID: "campaign", AgentID: "review", BaselineVersion: 1, CandidateVersion: 2}
	base := receipt{Dataset: "suite", Run: "private", Trials: 6, K: 3, PassAll: .5, LatencyMS: 9, Tokens: 50}
	other := base
	other.PassAll = 1
	paired := comparison{Baseline: base, Candidate: other}
	ev := evidence{Subject: subjectDigest(q), Targeted: paired, Anchor: paired, Holdout: &paired, HoldoutGroups: 2}
	measure := func() evo.CandidateHistory {
		raw, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		p := evo.CandidateHistory{Ordinal: 1, Version: 2}
		HistoricalMeasurements(q, raw, &p)
		return p
	}
	got := measure()
	if got.Holdout == nil || got.Holdout.Cases != 2 || got.Holdout.Baseline.Passed != 1 || got.Holdout.Candidate.Passed != 2 {
		t.Fatal("missing paired result")
	}
	for _, groups := range []int{0, 1, 3} {
		ev.HoldoutGroups = groups
		if hidden := measure().Holdout; hidden == nil || hidden.Cases != 2 || hidden.Baseline != nil || hidden.Candidate != nil {
			t.Fatal("duplicate or unverifiable holdout revealed")
		}
	}
	ev.Holdout.Baseline.Trials = 3
	if got := measure(); got.Holdout != nil {
		t.Fatal("mismatched trials reported")
	}
	ev.Holdout.Candidate.Trials = 3
	ev.Holdout.Baseline.PassAll = 0
	if got := measure(); got.Holdout == nil || got.Holdout.Cases != 1 || got.Holdout.Candidate != nil || got.Holdout.Baseline != nil {
		t.Fatal("single example disclosed")
	}
	q.CampaignID = "another"
	if got := measure(); got.Holdout != nil || got.Training != nil || got.Anchor != nil {
		t.Fatal("cross-campaign replay")
	}
}
