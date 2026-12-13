package rollout

import (
	"errors"
	"math"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

func TestBriefingContentGate(t *testing.T) {
	p := wire.Policy{Enabled: true, Mode: wire.AutoCanary, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 2, MaxFrictionRateDelta: .15}
	arm := func(tp, correct, bad int64) wire.BriefingCohort {
		return wire.BriefingCohort{TruePositives: tp, ContentCorrect: correct, ContentIncorrect: bad, TrueNegatives: 5000}
	}
	for _, tc := range []struct {
		name                string
		baseline, candidate wire.BriefingCohort
		stat                bool
		want                string
	}{
		{"missing candidate reviews", arm(2, 2, 0), arm(2, 0, 0), false, wire.CanaryActive},
		{"partial candidate reviews", arm(2, 2, 0), arm(3, 2, 0), false, wire.CanaryActive},
		{"partial control reviews", arm(3, 2, 0), arm(2, 2, 0), false, wire.CanaryActive},
		{"all reviewed clean", arm(2, 2, 0), arm(2, 2, 0), false, wire.Promoted},
		{"unreviewed cannot hide regression", arm(2, 2, 0), arm(1000, 0, 1), false, wire.RolledBack},
		{"unchanged decisions wrong SKU", arm(2, 2, 0), arm(2, 0, 2), false, wire.RolledBack},
		{"unresolved within margin", arm(10, 10, 0), arm(10, 9, 1), false, wire.CanaryActive},
		{"error counts compared as rates", arm(2, 1, 1), arm(4, 2, 2), false, wire.Promoted},
		{"fewer errors", arm(2, 0, 2), arm(2, 2, 0), false, wire.Promoted},
		{"statistical regression", arm(5000, 5000, 0), arm(5000, 2000, 3000), true, wire.RolledBack},
		{"statistical improvement", arm(5000, 2000, 3000), arm(5000, 5000, 0), true, wire.Promoted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p.StatisticalGate = tc.stat
			trial := wire.BriefingTrial{Baseline: tc.baseline, Candidate: tc.candidate, RequiresPublish: true, RequiresSuppress: true}
			decision, err := (Conversations{}).Decide(p, &trial, false)
			if err != nil || decision.Status != tc.want || decision.ContentRegression != (tc.want == wire.RolledBack) || decision.Regression != "" {
				t.Fatalf("got %+v %v, want %s", decision, err, tc.want)
			}
		})
	}
	for _, invalid := range []wire.BriefingCohort{arm(1, -1, 0), arm(1, 0, -1), arm(2, 2, 1),
		{TruePositives: math.MaxInt64, ContentCorrect: math.MaxInt64, ContentIncorrect: math.MaxInt64}} {
		if _, err := briefingCounts(invalid); !errors.Is(err, api.ErrInvalid) {
			t.Fatal("invalid content aggregate", invalid, err)
		}
	}
}

func TestBriefingContentCannotPromoteWithoutCandidatePublications(t *testing.T) {
	p := wire.Policy{Enabled: true, Mode: wire.AutoCanary, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 2}
	trial := wire.BriefingTrial{RequiresPublish: true, Baseline: wire.BriefingCohort{FalseNegatives: 2}}
	for n := int64(0); n <= 2; n++ {
		trial.Candidate = wire.BriefingCohort{FalseNegatives: 2 - n, TruePositives: n, ContentCorrect: n}
		decision, err := (Conversations{}).Decide(p, &trial, false)
		if err != nil || (decision.Status == wire.Promoted) != (n == 2) {
			t.Errorf("candidate published %d: got %+v %v", n, decision, err)
		}
	}
}

func TestCleanContentNeedsItsOwnStatisticalEvidence(t *testing.T) {
	// The miss-rate denominator includes all 220 expected publications.
	// The body denominator includes only the 20 actually sent.
	p := wire.Policy{Enabled: true, Mode: wire.AutoCanary, AllowedTargets: []string{wire.Prompt},
		StatisticalGate: true, MinCanaryRuns: 20, MaxFrictionRateDelta: .15}
	small := wire.BriefingCohort{TruePositives: 20, ContentCorrect: 20, FalseNegatives: 200}
	enough := wire.BriefingCohort{TruePositives: 1000, ContentCorrect: 1000, FalseNegatives: 200}
	for _, tc := range []struct {
		name               string
		control, candidate wire.BriefingCohort
		want               string
	}{
		{"sparse clean bodies", small, small, wire.CanaryActive},
		{"no control bodies", wire.BriefingCohort{FalseNegatives: 220}, enough, wire.CanaryActive},
		{"enough comparable evidence", enough, enough, wire.Promoted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trial := wire.BriefingTrial{RequiresPublish: true, Baseline: tc.control, Candidate: tc.candidate}
			got, err := (Conversations{}).Decide(p, &trial, false)
			if err != nil || got.Status != tc.want {
				t.Fatalf("got %+v (%v), want %s", got, err, tc.want)
			}
		})
	}
}
