package evalhost

import (
	"context"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/eval/drills"
	"go.uber.org/goleak"
)

func TestResilienceDrillScorecard(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	lab := ResilienceDrillLab()
	for _, p := range []struct {
		name  string
		probe drills.Probe
	}{
		{"tool_and_outbox", lab.Isolation}, {"provenance", lab.Provenance}, {"budgets", lab.Budgets}, {"brownout", lab.Brownout},
	} {
		t.Run(p.name, func(t *testing.T) {
			checks, err := p.probe(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(checks) == 0 {
				t.Fatal("missing evidence")
			}
			for _, c := range checks {
				if !c.Passed {
					t.Errorf("%s: %d %s", c.Name, c.Observed, c.Unit)
				}
			}
		})
	}
}
