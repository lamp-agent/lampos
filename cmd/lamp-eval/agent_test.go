package main

import (
	"bytes"
	"encoding/json"
	"github.com/lamp-agent/lampos/eval"
	"os"
	"path/filepath"
	"testing"
)

func TestAgentCLIReportsExecutedRevision(t *testing.T) {
	t.Setenv("LAMP_EVAL_AGENT_DSN", "")
	t.Setenv("LAMP_EVAL_TENANT_ID", "")
	t.Setenv("LAMP_EVAL_USER_ID", "")
	dir := t.TempDir()
	output := filepath.Join(dir, "report.json")
	var stdout, logs bytes.Buffer
	args := []string{"run", "--suite", "taubench", "--agent-id", "deep-researcher", "--store-dir", dir, "--output", output, "--require-pass"}
	if err := command(t.Context(), args, &stdout, &logs); err != nil {
		t.Fatal(err, logs.String())
	}
	raw, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	var report eval.RunResult
	if err = json.Unmarshal(raw, &report); err != nil {
		t.Fatal(err)
	}
	want := eval.AgentTarget{AgentID: "deep-researcher", AgentVersion: 1}
	if report.AgentTarget != want || len(report.Variants) != 1 || len(report.Variants[0].Trials) != 2 {
		t.Fatal(report.AgentTarget)
	}
	for _, trial := range report.Variants[0].Trials {
		if trial.Status != eval.TrialPassed || trial.Episode.AgentTarget != want {
			t.Fatal(trial.Status, trial.Error, trial.Episode.AgentTarget)
		}
	}
	for _, invalid := range [][]string{
		{"--suite", "osworld", "--agent-id", "deep-researcher"},
		{"--agent-version", "1"}, {"--agent-id", "deep-researcher", "--agent-version", "0"},
		{"--agent-id", "deep-researcher", "--agent-version", "99"}, {"--agent-id", "absent-blueprint"},
	} {
		if err := command(t.Context(), append([]string{"run", "--store-dir", dir}, invalid...), &stdout, &logs); err == nil {
			t.Fatal("accepted invalid target", invalid)
		}
	}
}
