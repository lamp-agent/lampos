package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/registry"
)

func builtinTestRevision(t *testing.T, id string) int {
	t.Helper()
	seeds, err := registry.Builtins()
	if err != nil {
		t.Fatal(err)
	}
	for _, seed := range seeds {
		if seed.Definition.ID == id {
			return seed.Version.Version
		}
	}
	t.Fatalf("missing builtin %s", id)
	return 0
}

// Exercise the CLI, native model tool loop, Hands workspace and independent
// grading observations. Per-trial target metadata alone cannot satisfy this check.
func TestOSWorldCLIUsesSelectedActor(t *testing.T) {
	t.Setenv("LAMP_EVAL_AGENT_DSN", "")
	t.Setenv("LAMP_EVAL_HANDS_URL", "")
	t.Setenv("LAMP_EVAL_HANDS_MODE", "")
	for _, target := range []string{"computer-operator", "deep-researcher"} {
		t.Run(target, func(t *testing.T) {
			dir := t.TempDir()
			out := filepath.Join(dir, "report.json")
			revision := builtinTestRevision(t, target)
			var stdout, logs bytes.Buffer
			err := command(t.Context(), []string{"run", "--suite", "osworld", "--agent-id", target, "--agent-version", strconv.Itoa(revision), "--output", out, "--store-dir", dir, "--require-pass"}, &stdout, &logs)
			allowed := target == "computer-operator"
			if (err == nil) != allowed {
				t.Fatal("unexpected CLI result", err, logs.String())
			}
			raw, err := os.ReadFile(out)
			if err != nil {
				t.Fatal(err)
			}
			var r eval.RunResult
			if err = json.Unmarshal(raw, &r); err != nil {
				t.Fatal(err)
			}
			if r.AgentID != target || r.AgentVersion != revision || len(r.Variants) != 1 || len(r.Variants[0].Trials) == 0 {
				t.Fatal("unexpected OSWorld report", r.AgentTarget)
			}
			observed := map[string]bool{}
			for _, tr := range r.Variants[0].Trials {
				if !allowed {
					if tr.Status != eval.TrialError || !strings.Contains(tr.Error, "PERSONAL_COMPUTER") || tr.Episode.RunID != "" {
						t.Fatal("sandbox denial", tr.Status, tr.Error, tr.Episode.RunID)
					}
					continue
				}
				if tr.Error != "" || tr.Status != eval.TrialPassed || tr.Grade == nil || !tr.Grade.Passed || tr.Episode.AgentTarget != r.AgentTarget || tr.Episode.RunID == "" || tr.Episode.Owner.UserID == "osworld" || tr.Episode.Metrics.LLMSteps == nil || *tr.Episode.Metrics.LLMSteps < 2 {
					t.Fatal("native trial failed", tr.Status, tr.Error, tr.Grade, tr.Episode.AgentTarget)
				}
				for _, o := range tr.Episode.Trace {
					if o.Type == eval.ToolExecutedEvent {
						var call eval.ToolObservation
						if err = json.Unmarshal(o.Data, &call); err != nil {
							t.Fatal(err)
						}
						observed[call.Name] = true
					}
				}
			}
			if allowed && (!observed["computer_exec"] || !observed["computer_browser_type"]) {
				t.Fatal("candidate workspace actions absent", observed)
			}
		})
	}
}
