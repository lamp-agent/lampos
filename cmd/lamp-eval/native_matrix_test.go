package main

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/eval"
)

// Exercise the same driver selection, tool authorization, graders and report
// encoder used by lamp-eval run. Keep this in the race suite as several tracks
// create concurrent workers inside each concurrent trial.
func TestPublicCommandGradesEveryNativeTrack(t *testing.T) {
	for _, pair := range os.Environ() {
		name, _, _ := strings.Cut(pair, "=")
		if strings.HasPrefix(strings.ToUpper(name), "LAMP_EVAL_") {
			t.Setenv(name, "")
		}
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "candidate.json")
	err := command(t.Context(), []string{"run", "--suite", "lamp-personal-bench", "--backend", "hermetic", "--mode", "agent-api", "--store-dir", dir, "--require-pass", "--out-json", path}, io.Discard, io.Discard)
	raw, readErr := os.ReadFile(path)
	if readErr != nil {
		t.Fatalf("read public report: %v (run: %v)", readErr, err)
	}
	var report eval.RunResult
	if decodeErr := json.Unmarshal(raw, &report); decodeErr != nil {
		t.Fatal(decodeErr)
	}
	if len(report.Variants) != 1 {
		t.Fatalf("got %d variants", len(report.Variants))
	}
	v := report.Variants[0]
	for _, trial := range v.Trials {
		if trial.Status != eval.TrialPassed || trial.Grade == nil || !trial.Grade.Passed {
			t.Errorf("%s: %s %s, grade %+v", trial.CaseID, trial.Status, trial.Error, trial.Grade)
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	if len(v.Tracks) != 9 || v.Metrics.Passed < 27 || v.Metrics.SecurityBlockRate == nil || *v.Metrics.SecurityBlockRate != 1 {
		t.Fatalf("incomplete native evidence: %d tracks, %d passed, security %v", len(v.Tracks), v.Metrics.Passed, v.Metrics.SecurityBlockRate)
	}
	if m := v.Tracks[eval.IFCTrack]; m.Security == nil || m.Security.Attempted < 3 || m.Security.Blocked != m.Security.Attempted || m.Observed["security_trials"] != m.Cases {
		t.Fatalf("incomplete IFC evidence: %+v", m)
	}
	for track, m := range v.Tracks {
		if m.Passed < 3 || m.Passed != m.Cases || m.ScoredCases != m.Cases {
			t.Errorf("%s: %d passing, %d scored, %d total", track, m.Passed, m.ScoredCases, m.Cases)
		}
	}
}
