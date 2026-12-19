package agenteval

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type testProfiles struct{ Profiles }

func TestToolTrialRejectsSharedQueue(t *testing.T) {
	for _, repo := range []store.Repository{store.NewMemory(), store.NewPostgres(nil)} {
		e := EvalTrial[testProfiles]{Repository: repo, Options: TrialOptions[testProfiles]{Repository: repo, agent: &registry.Snapshot{}, arena: true, checkAgent: func(context.Context) error { return nil }}}
		var cfg engine.Config
		if err := e.configureFixtureQueue(&cfg); err == nil || cfg.Durable != nil {
			t.Fatal("admitted fixture on shared store")
		}
	}
}

func TestCreatorRestraintRequiresEveryOffer(t *testing.T) {
	request := providers.ChatRequest{Tools: []providers.ToolDefinition{{Name: "lookup"}, {Name: "refund"}}}
	for _, edit := range []string{"unchanged", "none", "duplicate", "subset", "substitution", "absent", "disabled"} {
		t.Run(edit, func(t *testing.T) {
			trial := &EvalTrial[testProfiles]{}
			f := &fixtureReplay[testProfiles]{ep: trial, turn: 1, catalog: fixtureCatalog{names: []string{"lookup", "refund"}}}
			first := request
			switch edit {
			case "none":
				first.Tools = nil
			case "duplicate":
				first.Tools = []providers.ToolDefinition{{Name: "lookup"}, {Name: "lookup"}}
			case "subset":
				first.Tools = first.Tools[:1]
			case "substitution":
				first.Tools = []providers.ToolDefinition{{Name: "lookup"}, {Name: "other"}}
			case "disabled":
				first.ToolChoice = &providers.ToolChoice{Mode: "none"}
			}
			if edit != "absent" {
				f.observeOffer(first)
			}
			f.nextTurn()
			f.observeOffer(request)
			f.finish()
			var counts eval.ToolFixtureObservation
			if len(trial.trace) != 1 || json.Unmarshal(trial.trace[0].Data, &counts) != nil ||
				(counts.Offered == 2) != (edit == "unchanged") {
				t.Fatal("catalog evidence did not match both actual model requests")
			}
		})
	}
}
