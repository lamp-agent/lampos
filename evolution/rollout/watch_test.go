package rollout

import (
	"testing"

	wire "github.com/lamp-agent/lampos/api/evolution"
)

func TestWatchdogUsesDistinctTerminalRunRates(t *testing.T) {
	p := wire.Policy{Enabled: true, Mode: wire.AutoCanary, AllowedTargets: []string{wire.Prompt}, MinCanaryRuns: 5, MaxFrictionRateDelta: .10}
	for _, tc := range []struct {
		name           string
		active, canary Cohort
		want           string
	}{
		{"missing control", Cohort{}, Cohort{5, 0, 0}, wire.CanaryActive},
		{"minimum observations", Cohort{10, 1, 0}, Cohort{4, 0, 0}, wire.CanaryActive},
		{"worse within rollback threshold", Cohort{10, 1, 0}, Cohort{5, 1, 0}, wire.CanaryActive},
		{"friction spike", Cohort{10, 1, 0}, Cohort{5, 2, 0}, wire.RolledBack},
		{"error spike", Cohort{10, 0, 0}, Cohort{5, 0, 1}, wire.RolledBack},
		{"healthy", Cohort{8, 2, 1}, Cohort{5, 1, 0}, wire.Promoted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Decision(p, tc.active, tc.canary)
			if err != nil || got != tc.want {
				t.Fatalf("got %q %v; want %q", got, err, tc.want)
			}
		})
	}
	if _, err := Decision(p, Cohort{5, 6, 0}, Cohort{1, 0, 0}); err == nil {
		t.Fatal("duplicate numerator accepted")
	}
}
