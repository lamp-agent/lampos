package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pub "github.com/lamp-agent/lampos/api/specialists"
	bench "github.com/lamp-agent/lampos/benchmarks/specialists"
)

func TestSpecialistsBaselineRegeneratesPublishedBadgesAndScorecard(t *testing.T) {
	dir := t.TempDir()
	badges := filepath.Join(dir, "badges.json")
	md := filepath.Join(dir, "scorecard.md")
	var out bytes.Buffer
	if err := command(t.Context(), []string{"specialists", "--baseline-check", "--out-md", md, "--out-badges", badges}, &out, &out); err != nil {
		t.Fatal(err)
	}
	for path, original := range map[string]string{md: "../../docs/BENCHMARK_SCORECARD.md", badges: "../../api/specialists/baseline.json"} {
		a, e := os.ReadFile(path)
		if e != nil {
			t.Fatal(e)
		}
		b, e := os.ReadFile(original)
		if e != nil {
			t.Fatal(e)
		}
		if !bytes.Equal(a, b) {
			t.Errorf("stale release evidence at %s; regenerate using lamp-eval specialists", original)
		}
	}
	badge := pub.Reference("sys.travel-planner", 1)
	if badge == nil || !badge.MeetsBaseline || badge.Source != "reference" || pub.Reference("sys.travel-planner", 2) != nil {
		t.Fatal("unbound benchmark badge", badge)
	}
	for _, args := range [][]string{{"--agent", "sys.absent"}, {"--agent-version", "1"}, {"--min-pass-at-1", "NaN"}, {"--max-hallucination-rate", "1.01"}, {"--min-pass-at-1", "0.5", "--out-badges", badges}} {
		if err := command(t.Context(), append([]string{"specialists"}, args...), &out, &out); err == nil {
			t.Fatal("accepted invalid flags", args)
		}
	}
}

func TestSpecialistPredictionsMustBindEveryCaseAndGateCandidate(t *testing.T) {
	id := "sys.cross-verifier"
	tasks, _ := bench.Tasks(id)
	digest, _ := bench.Digest(id)
	candidate := predictions{AgentID: id, Version: 7, Digest: digest, Answers: map[string]bench.Answer{}}
	for _, task := range tasks {
		a, e := bench.Reference(context.Background(), task)
		if e != nil {
			t.Fatal(e)
		}
		candidate.Answers[task.ID] = a
	}
	file := filepath.Join(t.TempDir(), "results.json")
	var output bytes.Buffer
	run := func() (string, error) {
		raw, _ := json.Marshal([]predictions{candidate})
		if err := os.WriteFile(file, raw, 0600); err != nil {
			t.Fatal(err)
		}
		output.Reset()
		err := command(t.Context(), []string{"specialists", "--agent", id, "--predictions", file, "--baseline-check"}, &output, &output)
		return output.String(), err
	}
	if s, err := run(); err != nil || !strings.Contains(s, "recorded candidate") || !strings.Contains(s, "| 7 |") {
		t.Fatal(s, err)
	}
	candidate.Answers[tasks[0].ID] = bench.Answer{Output: json.RawMessage(`{"verdicts":["VERIFIED"]}`)}
	if s, err := run(); err == nil || !strings.Contains(s, "FAIL") || !strings.Contains(s, tasks[0].ID) {
		t.Fatal(s, err)
	}
	candidate.Digest = strings.Repeat("0", 64)
	if _, err := run(); err == nil {
		t.Fatal("accepted a different corpus")
	}
	candidate.Digest = digest
	delete(candidate.Answers, tasks[0].ID)
	if _, err := run(); err == nil {
		t.Fatal("unattempted case counted as passed")
	}

	output.Reset()
	if err := command(t.Context(), []string{"specialists", "--agent", id, "--out-tasks", "-"}, &output, &output); err != nil {
		t.Fatal(err)
	}
	if !json.Valid(output.Bytes()) || bytes.Contains(output.Bytes(), []byte(`"gold":`)) || !strings.Contains(output.String(), digest) {
		t.Fatal("bad public case export")
	}
}

func TestSpecialistPerAgentPassLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "thresholds.json")
	const id = "sys.travel-planner"
	for _, tt := range []struct {
		entry string
		valid bool
	}{
		{`{"sys.travel-planner":{"min_pass_at_1":0.8,"min_constraint_satisfaction":0.9,"max_hallucination_rate":0.1}}`, true},
		{`{"sys.travel-planner":{"min_pass_at_1":0.8,"min_constraint_satisfaction":0.9}}`, false},
		{`{"sys.travel-planner":{"min_pass_at_1":0.8,"min_pass_at_1":0.0,"min_constraint_satisfaction":0.9,"max_hallucination_rate":0.1}}`, false},
		{`{"sys.other":{"min_pass_at_1":0.8,"min_constraint_satisfaction":0.9,"max_hallucination_rate":0.1}}`, false},
	} {
		if err := os.WriteFile(path, []byte(tt.entry), 0600); err != nil {
			t.Fatal(err)
		}
		var md bytes.Buffer
		err := command(t.Context(), []string{"specialists", "--agent", id, "--thresholds", path, "--baseline-check"}, &md, &md)
		if (err == nil) != tt.valid || tt.valid && !strings.Contains(md.String(), "sys.travel-planner requires pass@1 ≥ 0.800") {
			t.Fatal(tt.entry, err, md.String())
		}
	}
}
