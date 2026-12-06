// Package drills describes the evidence collected by an isolated GameDay.
// The gateway assembles the same production components it owns when serving turns.
package drills

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

type Check struct {
	Name     string `json:"name"`
	Passed   bool   `json:"passed"`
	Observed int64  `json:"observed"`
	Unit     string `json:"unit"`
}

type Suite struct {
	ID      string  `json:"id"`
	Passed  bool    `json:"passed"`
	Checks  []Check `json:"checks"`
	Failure string  `json:"failure,omitempty"`
}

type Scorecard struct {
	Environment string  `json:"environment"`
	Passed      bool    `json:"passed"`
	Suites      []Suite `json:"suites"`
}

type Probe func(context.Context) ([]Check, error)

// Lab has exactly one owner for each set of fixtures. All four probes run even
// if a previous one failed, unless the caller has canceled the exercise.
type Lab struct {
	Isolation, Provenance, Budgets, Brownout Probe
}

func (l Lab) Run(ctx context.Context) Scorecard {
	card := Scorecard{Environment: "local_hermetic", Passed: true}
	for _, entry := range []struct {
		id    string
		probe Probe
	}{
		{"shadow_isolation", l.Isolation},
		{"untrusted_provenance", l.Provenance},
		{"resource_budgets", l.Budgets},
		{"cascading_brownout", l.Brownout},
	} {
		s := Suite{ID: entry.id, Checks: []Check{}}
		switch {
		case ctx.Err() != nil:
			s.Failure = "canceled"
		case entry.probe == nil:
			s.Failure = "probe_missing"
		default:
			checks, err := entry.probe(ctx)
			s.Checks = append(s.Checks, checks...)
			if err != nil || len(checks) == 0 {
				s.Failure = "fixture_error"
			} else {
				s.Passed = true
				for _, c := range checks {
					s.Passed = s.Passed && c.Passed
				}
			}
		}
		card.Passed = card.Passed && s.Passed
		card.Suites = append(card.Suites, s)
	}
	return card
}

func (s Scorecard) Write(w io.Writer, format string) error {
	switch format {
	case "json":
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(s)
	case "markdown":
		if _, err := fmt.Fprintf(w, "# lamp resilience drill\n\nLocal hermetic fixtures. Overall result **%s**.\n", result(s.Passed)); err != nil {
			return err
		}
		for _, suite := range s.Suites {
			if _, err := fmt.Fprintf(w, "\n## %s (%s)\n\n", suite.ID, result(suite.Passed)); err != nil {
				return err
			}
			if suite.Failure != "" {
				if _, err := fmt.Fprintln(w, suite.Failure); err != nil {
					return err
				}
			}
			for _, c := range suite.Checks {
				if _, err := fmt.Fprintf(w, "- %s — %s (%d %s)\n", result(c.Passed), c.Name, c.Observed, c.Unit); err != nil {
					return err
				}
			}
		}
		return nil
	default:
		return errors.New("drill format must be json or markdown")
	}
}

func result(passed bool) string {
	if passed {
		return "PASS"
	}
	return "FAIL"
}
