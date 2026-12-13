package rollout

import (
	"errors"
	"math"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

func TestBriefingDecisionRequiresEachExpectedPopulation(t *testing.T) {
	p := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 2, MaxFrictionRateDelta: .15}
	good := wire.BriefingCohort{TruePositives: 2, TrueNegatives: 2}
	complete := wire.BriefingTrial{RequiresPublish: true, RequiresSuppress: true, Baseline: good, Candidate: good}
	chat := Cohort{Runs: 2}
	check := func(name string, base, canary Cohort, b *wire.BriefingTrial, requireChat bool, want string) {
		t.Helper()
		if b != nil {
			b.Baseline.ContentCorrect = b.Baseline.TruePositives
			b.Candidate.ContentCorrect = b.Candidate.TruePositives
		}
		state, err := DecisionWithBriefings(p, base, canary, b, requireChat)
		if err != nil || state != want {
			t.Errorf("%s: got %q (%v), want %q", name, state, err, want)
		}
	}
	check("ordinary chat", chat, chat, nil, false, wire.Promoted)
	check("no briefing data", Cohort{}, Cohort{}, nil, false, wire.CanaryActive)
	check("events alone", Cohort{}, Cohort{}, &complete, false, wire.Promoted)
	check("mixed requires answers", chat, Cohort{Runs: 1}, &complete, true, wire.CanaryActive)
	check("mixed complete", chat, chat, &complete, true, wire.Promoted)
	check("chat still vetoes", chat, Cohort{Runs: 1, FrictionRuns: 1}, &complete, false, wire.RolledBack)
	for _, tc := range []struct {
		name string
		edit func(*wire.BriefingTrial)
		want string
	}{
		{"missing publish", func(b *wire.BriefingTrial) { b.Baseline.TruePositives = 1; b.Baseline.TrueNegatives = 500 }, wire.CanaryActive},
		{"missing suppress", func(b *wire.BriefingTrial) { b.Candidate.TrueNegatives = 0; b.Candidate.TruePositives = 500 }, wire.CanaryActive},
		{"control pending", func(b *wire.BriefingTrial) { b.Baseline.Pending++ }, wire.CanaryActive},
		{"winner pending", func(b *wire.BriefingTrial) { b.Candidate.Pending++ }, wire.CanaryActive},
		{"failure not diluted by pending", func(b *wire.BriefingTrial) { b.Candidate.Failed++; b.Candidate.Pending = 1000 }, wire.RolledBack},
		{"failed not a decision", func(b *wire.BriefingTrial) { b.Baseline.TrueNegatives--; b.Baseline.Failed++ }, wire.CanaryActive},
		{"missed alert lost among quiet runs", func(b *wire.BriefingTrial) { b.Candidate.FalseNegatives = 1; b.Candidate.TrueNegatives = 1000 }, wire.RolledBack},
		{"noisy alert lost among true alerts", func(b *wire.BriefingTrial) { b.Candidate.FalsePositives = 1; b.Candidate.TruePositives = 1000 }, wire.RolledBack},
		{"publish only", func(b *wire.BriefingTrial) { b.RequiresSuppress = false; b.Candidate.TrueNegatives = 0 }, wire.Promoted},
		{"suppress only", func(b *wire.BriefingTrial) { b.RequiresPublish = false; b.Baseline.TruePositives = 0 }, wire.Promoted},
		{"unrequired class vetoes", func(b *wire.BriefingTrial) { b.RequiresPublish = false; b.Candidate.FalseNegatives = 1 }, wire.RolledBack},
		{"within margin but worse", func(b *wire.BriefingTrial) { b.Candidate.TrueNegatives = 9; b.Candidate.FalsePositives = 1 }, wire.CanaryActive},
		{"different population mix", func(b *wire.BriefingTrial) {
			b.Baseline.TruePositives = 20
			b.Baseline.FalseNegatives = 10
			b.Candidate.FalseNegatives = 1
			b.Candidate.TrueNegatives = 30
		}, wire.Promoted},
	} {
		b := complete
		tc.edit(&b)
		check(tc.name, chat, chat, &b, true, tc.want)
	}
	p.StatisticalGate = true
	check("low power", Cohort{}, Cohort{}, &complete, false, wire.CanaryActive)
	strong := wire.BriefingCohort{TruePositives: 5000, TrueNegatives: 5000}
	complete.Baseline, complete.Candidate = strong, strong
	check("statistical promotion", Cohort{}, Cohort{}, &complete, false, wire.Promoted)
	complete.Candidate.FalsePositives = 5000
	check("statistical rollback", Cohort{}, Cohort{}, &complete, false, wire.RolledBack)
}

func TestStatisticalBriefingZeroMargin(t *testing.T) {
	p := wire.Policy{Enabled: true, Mode: wire.AutoCanary, AllowedTargets: []string{wire.Prompt},
		MinCanaryRuns: 100, StatisticalGate: true, MaxFrictionRateDelta: 0}
	improving := wire.BriefingTrial{
		RequiresPublish: true, RequiresSuppress: true,
		Baseline: wire.BriefingCohort{
			Failed: 2000, TruePositives: 3000, FalseNegatives: 2000, ContentCorrect: 3000,
			TrueNegatives: 3000, FalsePositives: 2000,
		},
		Candidate: wire.BriefingCohort{TruePositives: 5000, TrueNegatives: 5000, ContentCorrect: 5000},
	}
	for _, tc := range []struct {
		name string
		edit func(*wire.BriefingTrial)
		want string
	}{
		{"all three rates improved", func(*wire.BriefingTrial) {}, wire.Promoted},
		{"health unchanged at zero", func(b *wire.BriefingTrial) { b.Baseline.Failed = 0 }, wire.CanaryActive},
		{"miss rate unchanged at zero", func(b *wire.BriefingTrial) { b.Baseline.FalseNegatives = 0 }, wire.CanaryActive},
		{"noise unchanged at zero", func(b *wire.BriefingTrial) { b.Baseline.FalsePositives = 0 }, wire.CanaryActive},
		{"publish arm too small", func(b *wire.BriefingTrial) { b.Candidate.TruePositives = 99; b.Candidate.ContentCorrect = 99 }, wire.CanaryActive},
		{"suppress arm missing", func(b *wire.BriefingTrial) { b.Candidate.TrueNegatives = 0 }, wire.CanaryActive},
		{"suppress not required", func(b *wire.BriefingTrial) {
			b.RequiresSuppress = false
			b.Candidate.TrueNegatives = 0
		}, wire.Promoted},
		{"unreviewed control", func(b *wire.BriefingTrial) { b.Baseline.Pending++ }, wire.CanaryActive},
		{"unreviewed candidate", func(b *wire.BriefingTrial) { b.Candidate.Pending++ }, wire.CanaryActive},
		{"failure veto", func(b *wire.BriefingTrial) { b.Candidate.Failed = 10000 }, wire.RolledBack},
		{"miss veto", func(b *wire.BriefingTrial) { b.Candidate.FalseNegatives = 10000 }, wire.RolledBack},
		{"optional noise veto even while pending", func(b *wire.BriefingTrial) {
			b.RequiresSuppress = false
			b.Candidate.Pending++
			b.Candidate.FalsePositives = 10000
		}, wire.RolledBack},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := improving
			tc.edit(&b)
			got, err := DecisionWithBriefings(p, Cohort{}, Cohort{}, &b, false)
			if err != nil || got != tc.want {
				t.Fatalf("got %q (%v), want %q", got, err, tc.want)
			}
		})
	}
	for _, tc := range []struct {
		name string
		chat Cohort
		want string
	}{
		{"chat both improved", Cohort{Runs: 5000, FrictionRuns: 2000, FailedRuns: 2000}, wire.Promoted},
		{"chat only friction improved", Cohort{Runs: 5000, FrictionRuns: 2000}, wire.CanaryActive},
		{"chat only failures improved", Cohort{Runs: 5000, FailedRuns: 2000}, wire.CanaryActive},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := DecisionWithBriefings(p, tc.chat, Cohort{Runs: 5000}, &improving, true)
			if err != nil || got != tc.want {
				t.Fatalf("got %q (%v), want %q", got, err, tc.want)
			}
		})
	}
}

func TestBriefingDecisionRejectsInconsistentCohorts(t *testing.T) {
	p := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}}
	for _, b := range []wire.BriefingTrial{
		{},
		{RequiresPublish: true, Baseline: wire.BriefingCohort{FalseNegatives: -1}},
		{RequiresSuppress: true, Candidate: wire.BriefingCohort{TrueNegatives: math.MaxInt64, Failed: 1}},
		{RequiresPublish: true, Candidate: wire.BriefingCohort{Pending: -1}},
	} {
		if _, err := DecisionWithBriefings(p, Cohort{}, Cohort{}, &b, false); !errors.Is(err, api.ErrInvalid) {
			t.Fatal("invalid briefing cohort", err)
		}
	}
}

func TestBriefingDecisionEnforcesPolicyWithoutChat(t *testing.T) {
	good := wire.BriefingCohort{TruePositives: 100}
	b := &wire.BriefingTrial{RequiresPublish: true, Baseline: good, Candidate: good}
	state, err := DecisionWithBriefings(wire.Policy{}, Cohort{}, Cohort{}, b, false)
	if err != nil || state != wire.RolledBack {
		t.Fatalf("disabled campaign: got %q (%v)", state, err)
	}
	p := wire.Policy{Enabled: true, Mode: wire.AutoCanary, AllowedTargets: []string{wire.Prompt},
		StatisticalGate: true, MaxFrictionRateDelta: -1}
	if _, err := DecisionWithBriefings(p, Cohort{}, Cohort{}, b, false); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("invalid threshold: got %v", err)
	}
}
