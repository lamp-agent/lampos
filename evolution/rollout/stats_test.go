package rollout

import (
	"math"
	"testing"

	wire "github.com/lamp-agent/lampos/api/evolution"
)

func TestWilsonScoreBoundaries(t *testing.T) {
	const tolerance = 1e-9
	low, high := (binomial{0, 10}).wilson95()
	if math.Abs(low) > tolerance || math.Abs(high-.2775327999) > tolerance {
		t.Fatalf("zero events: [%v, %v]", low, high)
	}
	low, high = (binomial{10, 10}).wilson95()
	if math.Abs(low-.7224672001) > tolerance || math.Abs(high-1) > tolerance {
		t.Fatalf("all events: [%v, %v]", low, high)
	}
}

func TestStatisticalWatchdog(t *testing.T) {
	p := wire.Policy{Enabled: true, Mode: wire.AutoCanary, AllowedTargets: []string{wire.Prompt},
		MinCanaryRuns: 100, MaxFrictionRateDelta: .10, StatisticalGate: true}
	for _, tc := range []struct {
		name           string
		active, canary Cohort
		want           string
	}{
		{"no control", Cohort{}, Cohort{20, 20, 20}, wire.CanaryActive},
		{"small noisy cohort", Cohort{5, 0, 0}, Cohort{5, 1, 1}, wire.CanaryActive},
		{"early friction rollback", Cohort{60, 3, 0}, Cohort{30, 22, 0}, wire.RolledBack},
		{"early failure rollback", Cohort{60, 3, 0}, Cohort{30, 1, 25}, wire.RolledBack},
		{"control below minimum", Cohort{99, 5, 5}, Cohort{1000, 40, 40}, wire.CanaryActive},
		{"canary below minimum", Cohort{1000, 75, 75}, Cohort{99, 0, 0}, wire.CanaryActive},
		{"point estimates alone inconclusive", Cohort{100, 20, 20}, Cohort{100, 20, 20}, wire.CanaryActive},
		{"Wilson alone cannot promote", Cohort{100, 5, 5}, Cohort{100, 5, 5}, wire.CanaryActive},
		{"failure evidence still inconclusive", Cohort{1000, 130, 650}, Cohort{1000, 120, 730}, wire.CanaryActive},
		{"non-inferior with both metrics slightly higher", Cohort{5000, 500, 100}, Cohort{2000, 230, 45}, wire.Promoted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Decision(p, tc.active, tc.canary)
			if err != nil || got != tc.want {
				t.Fatalf("got %q (%v), want %q", got, err, tc.want)
			}
		})
	}
}

func TestSequentialLikelihoodWithUnequalCohorts(t *testing.T) {
	active := binomial{240, 2400}
	canary := binomial{30, 300}
	margin := .10
	worse, llr := sequentialLogRatio(active, canary, margin)
	if worse || llr < math.Log(20) {
		t.Fatalf("non-inferiority evidence missing: worse=%v, log ratio=%v", worse, llr)
	}
	canary = binomial{110, 300}
	worse, llr = sequentialLogRatio(active, canary, margin)
	if !worse || llr < math.Log(40) {
		t.Fatalf("degradation evidence missing: worse=%v, log ratio=%v", worse, llr)
	}
	for _, tc := range []struct {
		active, canary binomial
		margin         float64
	}{
		{binomial{0, 20}, binomial{10, 10}, 0},
		{binomial{0, 20}, binomial{10, 10}, 1},
		{binomial{20, 20}, binomial{0, 10}, 0},
		{binomial{20, 20}, binomial{0, 10}, 1},
	} {
		_, llr := sequentialLogRatio(tc.active, tc.canary, tc.margin)
		if math.IsNaN(llr) {
			t.Fatalf("undefined log ratio at boundary: %+v", tc)
		}
	}
}
