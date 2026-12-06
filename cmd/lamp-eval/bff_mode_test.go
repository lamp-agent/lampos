package main

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	personalbench "github.com/lamp-agent/lampos/benchmarks/lamp-personal-bench"
	"github.com/lamp-agent/lampos/eval"
)

func TestPublicCLIBFFCanvasSkeletonAndHydration(t *testing.T) {
	dir := t.TempDir()
	cases, err := (personalbench.Loader{}).Load(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	const caseID = "coedit-release-canvas"
	var canvasCase eval.Case
	for _, c := range cases {
		if c.ID == caseID {
			canvasCase = c
			break
		}
	}
	if canvasCase.ID == "" {
		t.Fatal("missing co-editing benchmark case")
	}
	raw, err := json.Marshal(canvasCase)
	if err != nil {
		t.Fatal(err)
	}
	dataPath := filepath.Join(dir, "canvas.jsonl")
	if err := os.WriteFile(dataPath, append(raw, '\n'), 0600); err != nil {
		t.Fatal(err)
	}

	binDir := filepath.Join(dir, "bin")
	if err := os.Mkdir(binDir, 0700); err != nil {
		t.Fatal(err)
	}
	build := exec.CommandContext(t.Context(), "go", "build", "-o", binDir, "./cmd/lamp-eval", "./cmd/lamp-app")
	build.Dir = filepath.Join("..", "..")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build public binaries: %v\n%s", err, output)
	}
	suffix := ""
	if runtime.GOOS == "windows" {
		suffix = ".exe"
	}
	t.Setenv("LAMP_EVAL_APP_BIN", filepath.Join(binDir, "lamp-app"+suffix))
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	reportPath := filepath.Join(dir, "report.json")
	cli := exec.CommandContext(ctx, filepath.Join(binDir, "lamp-eval"+suffix), "run",
		"--suite", "lamp-personal-bench", "--track", canvasCase.Category, "--dataset-dir", dataPath,
		"--mode", "bff", "--store-dir", filepath.Join(dir, "reports"), "--out-json", reportPath, "--require-pass")
	output, runErr := cli.CombinedOutput()
	data, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("read CLI report: %v (process: %v)\n%s", err, runErr, output)
	}
	var r eval.RunResult
	if err := json.Unmarshal(data, &r); err != nil {
		t.Fatal(err)
	}
	if r.Mode != "bff" || len(r.Variants) != 1 || len(r.Variants[0].Trials) != 1 {
		t.Fatalf("unexpected mode or trial matrix: %+v", r)
	}
	variant := r.Variants[0]
	trial := variant.Trials[0]
	if runErr != nil || trial.Status != eval.TrialPassed || trial.CaseID != caseID {
		t.Fatalf("canvas trial %s, error %q, grade %+v; CLI %v\n%s", trial.Status, trial.Error, trial.Grade, runErr, output)
	}
	ms := trial.Episode.Metrics.BFFFirstSkeletonMS
	if ms == nil || *ms <= 0 || variant.Metrics.BFFFirstSkeletonP95MS == nil || *variant.Metrics.BFFFirstSkeletonP95MS != *ms {
		t.Fatalf("missing or inconsistent first-skeleton observation: %v, %+v", ms, variant.Metrics)
	}
	for _, event := range trial.Episode.Trace {
		if event.Type != "bff.view" {
			continue
		}
		var view struct {
			Completed bool   `json:"completed"`
			Matched   bool   `json:"matched_canvas"`
			Hydrates  int    `json:"hydrates"`
			TagLeaks  *int   `json:"tag_leaks"`
			Events    uint64 `json:"view_events"`
			Delivery  string `json:"upstream_delivery"`
		}
		if err := json.Unmarshal(event.Data, &view); err != nil {
			t.Fatal(err)
		}
		if !view.Completed || !view.Matched || view.Hydrates < 1 || view.TagLeaks == nil || *view.TagLeaks != 0 || view.Events < 3 || view.Delivery != "live_journal" {
			t.Fatalf("incomplete Canvas hydration or leaked presentation tag: %s", event.Data)
		}
		return
	}
	t.Fatal("no authenticated BFF presentation observation")
}
