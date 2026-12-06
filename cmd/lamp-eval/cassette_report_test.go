package main

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/runner"
)

func TestUnconsumedCassetteStillSavesSuccessfulTrialEvidence(t *testing.T) {
	dir := t.TempDir()
	tape, store := filepath.Join(dir, "tape"), filepath.Join(dir, "reports")
	run := func(mode, k string) (string, error) {
		path := filepath.Join(dir, mode+".json")
		return path, command(t.Context(), []string{"run", "--suite", "gaia", "--cassette-mode", mode,
			"--cassette-dir", tape, "--k", k, "--store-dir", store, "--out-json", path}, io.Discard, io.Discard)
	}
	if _, err := run("record", "2"); err != nil {
		t.Fatal(err)
	}
	path, err := run("replay", "1")
	if err == nil || !strings.Contains(err.Error(), "unconsumed cassette") {
		t.Fatalf("expected unconsumed second trial, got %v", err)
	}
	read := func(path string) eval.RunResult {
		t.Helper()
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var r eval.RunResult
		if err := json.Unmarshal(b, &r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	report := read(path)
	for _, r := range []eval.RunResult{report, read(filepath.Join(store, report.ID, "report.json"))} {
		if r.IncompleteReason != eval.CassetteValidationFailed || len(r.Variants) != 1 || len(r.Variants[0].Trials) != 1 {
			t.Fatalf("incomplete report was discarded or reported as complete: %+v", r)
		}
		trial := r.Variants[0].Trials[0]
		if trial.Status != eval.TrialPassed || trial.Episode.Metrics.LLMSteps == nil || *trial.Episode.Metrics.LLMSteps < 1 || trial.Episode.Metrics.CostUSD == nil {
			t.Fatalf("finished trial lost its grade, work or measured cost: %+v", trial)
		}
	}
}

func TestCompareExcludesDifferentProviderModesAndIncompleteRuns(t *testing.T) {
	base := gateReport()
	for _, change := range []func(*eval.RunResult){
		func(r *eval.RunResult) { r.CassetteMode = "record" },
		func(r *eval.RunResult) { r.CassetteMode = "replay" },
		func(r *eval.RunResult) { r.IncompleteReason = eval.CassetteValidationFailed },
		func(r *eval.RunResult) { r.IncompleteReason = eval.RunInterrupted },
	} {
		candidate := base
		change(&candidate)
		delta := runner.Compare(base, candidate).Deltas[0]
		if delta.Comparable || delta.CostUSD != nil || delta.PassAt1 != nil {
			t.Fatalf("mixed positive evidence from independent cohorts: %+v", delta)
		}
	}
}
