package rollout

import (
	"errors"
	"math"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

func TestBusinessOutcomeGate(t *testing.T) {
	policy := wire.Policy{Enabled: true, Mode: wire.AutoCanary, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 2, MaxFrictionRateDelta: .15}
	type arm = wire.BusinessOutcomeCohort
	ready := arm{Succeeded: 2}
	for _, tc := range []struct {
		name            string
		base, candidate arm
		stat            bool
		status, reason  string
	}{
		{"confirmed", ready, ready, false, wire.Promoted, ""},
		{"tie with no autonomous success", arm{Failed: 2}, arm{HumanHandoff: 2}, false, wire.CanaryActive, ""},
		{"recovered from zero baseline successes", arm{Failed: 2}, ready, false, wire.Promoted, ""},
		{"small control", arm{Succeeded: 1}, ready, false, wire.CanaryActive, ""},
		{"small candidate", ready, arm{Succeeded: 1}, false, wire.CanaryActive, ""},
		{"missing control", arm{Succeeded: 2, Pending: 1}, ready, false, wire.CanaryActive, ""},
		{"missing candidate", ready, arm{Succeeded: 2, Pending: 1}, false, wire.CanaryActive, ""},
		{"failure not diluted by pending", ready, arm{Failed: 1, Pending: 400}, false, wire.RolledBack, "failure_rate"},
		{"human takeover", ready, arm{Succeeded: 2, HumanHandoff: 1}, false, wire.RolledBack, "failure_rate"},
		{"handoff near margin", ready, arm{Succeeded: 9, HumanHandoff: 1}, false, wire.CanaryActive, ""},
		{"same rate different counts", arm{Succeeded: 2, Failed: 2}, arm{Succeeded: 1, HumanHandoff: 1}, false, wire.Promoted, ""},
		{"unsafe duplicate with no control", arm{}, arm{Duplicate: 1}, true, wire.RolledBack, "duplicate"},
		{"unsafe unintended with no control", arm{Pending: 1}, arm{Unintended: 1}, false, wire.RolledBack, "unintended"},
		{"better but unsafe", arm{Failed: 99}, arm{Succeeded: 99, Unintended: 1}, true, wire.RolledBack, "unintended"},
		{"enough statistical evidence", arm{Succeeded: 1000}, arm{Succeeded: 1000}, true, wire.Promoted, ""},
		{"insufficient statistical evidence", ready, ready, true, wire.CanaryActive, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := policy
			p.StatisticalGate = tc.stat
			healthy := Cohort{Runs: 1000}
			v, err := (Conversations{Baseline: healthy, Candidate: healthy, Outcomes: &wire.BusinessOutcomeTrial{Baseline: tc.base, Candidate: tc.candidate}}).Decide(p, nil, true)
			if err != nil || v.Status != tc.status || v.BusinessRegression != tc.reason {
				t.Fatalf("got %+v %v, want %s %s", v, err, tc.status, tc.reason)
			}
		})
	}
	for _, invalid := range []arm{{Failed: -1}, {Pending: -1}, {HumanHandoff: -1}, {Duplicate: -1}, {Unintended: -1}, {Succeeded: -1}, {Succeeded: math.MaxInt64, Duplicate: 1}, {Succeeded: math.MaxInt64, Pending: 1}} {
		if _, err := businessRate(invalid); !errors.Is(err, api.ErrInvalid) {
			t.Fatal("accepted invalid business counters", invalid)
		}
	}
}

func TestBusinessOutcomeAndBriefingAreIndependent(t *testing.T) {
	p := wire.Policy{Enabled: true, Mode: wire.AutoCanary, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 1}
	chat := Conversations{Baseline: Cohort{Runs: 1}, Candidate: Cohort{Runs: 1}}
	brief := wire.BriefingCohort{TrueNegatives: 500}
	b := &wire.BriefingTrial{RequiresSuppress: true, Baseline: brief, Candidate: brief}
	check := func(want string) {
		t.Helper()
		if got, err := chat.Decide(p, b, true); err != nil || got.Status != want {
			t.Fatalf("got %+v %v, want %s", got, err, want)
		}
	}
	check(wire.Promoted)
	chat.Outcomes = &wire.BusinessOutcomeTrial{Baseline: wire.BusinessOutcomeCohort{Succeeded: 1}}
	check(wire.CanaryActive)
	chat.Outcomes.Candidate.Succeeded = 1
	check(wire.Promoted)
	b.Candidate.Pending = 1
	check(wire.CanaryActive)
	chat.Pending = true
	chat.Outcomes.Candidate.Duplicate = 1
	check(wire.RolledBack)
}

func TestClosingEnrollmentRequiresEvidenceOnEveryGate(t *testing.T) {
	p := wire.Policy{Enabled: true, Mode: wire.AutoCanary, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 2, MaxFrictionRateDelta: .15}
	chat := Conversations{Baseline: Cohort{Runs: 1000}, Candidate: Cohort{Runs: 1000}, Pending: true}
	var brief *wire.BriefingTrial
	check := func(want bool) {
		t.Helper()
		got, err := chat.Decide(p, brief, true)
		if err != nil || got.Status != wire.CanaryActive || got.CloseEnrollment != want {
			t.Fatalf("got %+v %v, want active, closing=%t", got, err, want)
		}
	}
	check(false) // Keep collecting ordinary conversational and feedback-only trials.
	type arm = wire.BusinessOutcomeCohort
	chat.Outcomes = &wire.BusinessOutcomeTrial{Baseline: arm{Succeeded: 2}, Candidate: arm{Succeeded: 1, Pending: 50}}
	check(false)
	chat.Outcomes.Candidate.Succeeded = 2
	check(true)
	p.StatisticalGate = true
	check(false)
	chat.Outcomes.Baseline.Succeeded, chat.Outcomes.Candidate.Succeeded = 1000, 1000
	check(true)
	p.StatisticalGate = false
	chat.Outcomes.Baseline, chat.Outcomes.Candidate = arm{Failed: 2}, arm{HumanHandoff: 2}
	check(false)
	chat.Outcomes.Baseline, chat.Outcomes.Candidate = arm{Succeeded: 2}, arm{Succeeded: 2}
	check(true) // A projection backlog alone can require draining.
	chat.Pending = false
	brief = &wire.BriefingTrial{RequiresSuppress: true, Baseline: wire.BriefingCohort{TrueNegatives: 2},
		Candidate: wire.BriefingCohort{TrueNegatives: 1, Pending: 2}}
	check(false)
	brief.Candidate.TrueNegatives = 2
	check(true)
	chat.Outcomes.Candidate.Unintended = 1
	if got, err := chat.Decide(p, brief, true); err != nil || got.Status != wire.RolledBack || got.CloseEnrollment {
		t.Fatal("late unsafe outcome did not veto a mixed trial", got, err)
	}
}
