package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/lamp-agent/lampos/eval"
)

// Run the selected published coding Agent, its two scoped Hands operations
// and the verifier through the same command used by make eval-smoke.
func TestSWEMiniCLI(t *testing.T) {
	for _, k := range []string{"LAMP_EVAL_AGENT_DSN", "LAMP_EVAL_TENANT_ID", "LAMP_EVAL_USER_ID", "LAMP_EVAL_HANDS_URL", "LAMP_EVAL_HANDS_TOKEN", "LAMP_EVAL_HANDS_MODE", "LAMP_EVAL_HANDS_LEASE_LISTEN", "LAMP_EVAL_HANDS_TLS_CERT", "LAMP_EVAL_HANDS_TLS_KEY", "LAMP_EVAL_HANDS_IDLE_TTL", "LAMP_EVAL_HANDS_TRIAL_TTL"} {
		t.Setenv(k, "")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "mini.json")
	var out, diag bytes.Buffer
	if err := command(t.Context(), []string{"run", "--suite", "swebench", "--agent-id", "computer-operator", "--require-pass", "--store-dir", dir, "--out-json", path}, &out, &diag); err != nil {
		t.Fatalf("%v %s", err, diag.String())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var report eval.RunResult
	if err = json.Unmarshal(data, &report); err != nil {
		t.Fatal(err)
	}
	if report.AgentID != "computer-operator" || report.AgentVersion <= 0 || len(report.Variants) != 1 || len(report.Variants[0].Trials) != 1 {
		t.Fatal(report)
	}
	trial := report.Variants[0].Trials[0]
	var patch struct {
		Text string `json:"model_patch"`
	}
	if err = json.Unmarshal(trial.Episode.Output, &patch); err != nil {
		t.Fatal(err)
	}
	if trial.Status != eval.TrialPassed || trial.Grade.Criteria["fail_to_pass"] != 1 || trial.Grade.Criteria["pass_to_pass"] != 1 || patch.Text == "" {
		t.Fatal(trial)
	}
}
