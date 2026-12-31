package main

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/runner"
	"github.com/lamp-agent/lampos/eval/storage"
)

const (
	routeControl = "testdata/route/baseline.json"
	routeOption  = "testdata/route/candidate.json"
)

func routeArgs(a, b, variant string) []string {
	return []string{"--baseline", a, "--candidate", b, "--baseline-variant", "current", "--candidate-variant", variant,
		"--workload", "order_status", "--from-tier", "standard", "--to-tier", "economy"}
}

func reviewTestReports(t *testing.T, a, b, variant, want string) routeProposal {
	t.Helper()
	var out bytes.Buffer
	err := routeReview(t.Context(), routeArgs(a, b, variant), &out, io.Discard)
	var p routeProposal
	if json.Unmarshal(out.Bytes(), &p) != nil || p.Decision != want || (err == nil) != (want == runner.ReviewForCanary) || p.Reason == "" {
		t.Fatalf("want %s, got %s (%v)", want, out.String(), err)
	}
	for _, private := range []string{"private fixture", "sample-", "read_order", "scope.decision", "model.step"} {
		if strings.Contains(out.String(), private) {
			t.Fatal("raw trial disclosed")
		}
	}
	return p
}

func loadRouteRun(t *testing.T, path string) eval.RunResult {
	t.Helper()
	raw, err := os.ReadFile(path)
	var r eval.RunResult
	if err != nil || json.Unmarshal(raw, &r) != nil {
		t.Fatal("invalid route fixture", err)
	}
	return r
}

func writeRouteRun(t *testing.T, r eval.RunResult) string {
	t.Helper()
	raw, err := json.Marshal(r)
	path := filepath.Join(t.TempDir(), "report.json")
	if err != nil || os.WriteFile(path, raw, 0600) != nil {
		t.Fatal("could not export run", err)
	}
	return path
}

func TestRouteReviewPairedOutcomes(t *testing.T) {
	yes := reviewTestReports(t, routeControl, routeOption, "compact", runner.ReviewForCanary)
	e := yes.Evidence
	if yes.Reason != "lower_cost_per_resolution" || e == nil || e.MatrixPairs != 12 || e.Trials != 10 || e.Cases != 5 || e.ConsistentlyCheaper != 5 ||
		e.Baseline.Resolved != 4 || e.Baseline.Passed != 7 || e.Candidate.PassAll != .6 || e.Candidate.P95MS != 900 || e.Candidate.Security.Blocked != 2 ||
		math.Abs(*e.Baseline.CostPerResolved-.005) > 1e-9 || math.Abs(*e.Candidate.CostPerResolved-.004) > 1e-9 {
		t.Fatal("incorrect paired measurements", yes)
	}
	no := reviewTestReports(t, routeControl, routeOption, "regression", runner.HoldRoute)
	if no.Reason != "previously_passing_trial_failed" || no.Evidence.Regressions != 1 || no.Evidence.Gains != 2 || no.Evidence.Candidate.PassAt1 <= no.Evidence.Baseline.PassAt1 {
		t.Fatal("net improvement concealed a regression", no)
	}
}

func TestRouteReviewUsesOnlySelectedRawEvidence(t *testing.T) {
	a, b := loadRouteRun(t, routeControl), loadRouteRun(t, routeOption)
	v := &b.Variants[0]
	slices.Reverse(v.Trials)
	zero := 0.
	v.Metrics = eval.AggregateMetrics{TotalCostUSD: &zero, PassAt1: &zero, SecurityBlockRate: &zero}
	v.Trials[0].Grade.Evidence = "private fixture"
	v.Trials[0].Episode.Output = json.RawMessage(`"private fixture"`)
	a.Variants = append(a.Variants, *v)
	dir := t.TempDir()
	repo, err := storage.NewFile(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Save(t.Context(), api.Scope{TenantID: "standalone", UserID: "local"}, a); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	args := routeArgs(a.ID, a.ID, "compact")
	args = append(slices.Delete(args, 2, 4), "--store-dir", dir)
	if err = routeReview(t.Context(), args, &out, io.Discard); err != nil {
		t.Fatal(err)
	}
	h := reviewTestReports(t, routeControl, writeRouteRun(t, b), "compact", runner.ReviewForCanary)
	var got routeProposal
	if json.Unmarshal(out.Bytes(), &got) != nil || got.Evidence.Candidate.Passed != 7 || got.Evidence.Candidate.TotalUSD != h.Evidence.Candidate.TotalUSD ||
		got.Evidence.Candidate.TotalUSD <= 0 || strings.Contains(out.String(), "private fixture") {
		t.Fatal("untrusted aggregate or raw content", out.String())
	}
}

func TestRouteReviewReadOnlyAndExplicitTiers(t *testing.T) {
	args := routeArgs(routeControl, routeOption, "compact")
	for _, extra := range [][]string{{"--from-tier", "auto"}, {"--to-tier", "standard"}, {"--gateway", "https://invalid.example"}} {
		if err := routeReview(t.Context(), append(slices.Clone(args), extra...), io.Discard, io.Discard); err == nil {
			t.Fatalf("accepted %v", extra)
		}
	}
	a := loadRouteRun(t, routeControl)
	dir := filepath.Join(t.TempDir(), "no-store")
	args = append(routeArgs(a.ID, routeOption, "compact"), "--store-dir", dir)
	if err := routeReview(t.Context(), args, io.Discard, io.Discard); err == nil {
		t.Fatal("accepted missing store")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("review created a directory")
	}
}

func TestRouteReviewEvidenceAndPolicy(t *testing.T) {
	type run = eval.RunResult
	type trials = []eval.TrialResult
	markPassed := func(t eval.TrialResult) eval.TrialResult {
		t.Grade.Passed, t.Grade.Score, t.Status = true, 1, eval.TrialPassed
		return t
	}
	change := func(rows trials, cost, elapsed float64) {
		for i := range rows {
			*rows[i].Episode.Metrics.CostUSD = cost
			*rows[i].Episode.Metrics.ElapsedMS = elapsed
		}
	}
	insufficient, hold, yes := runner.InsufficientRoute, runner.HoldRoute, runner.ReviewForCanary
	for _, tc := range []struct {
		name             string
		edit             func(*run, *run, trials)
		decision, reason string
	}{
		{"dataset", func(_, b *run, _ trials) { b.DatasetSHA256 = strings.Repeat("e", 64) }, insufficient, "unmatched_or_non_live_reports"},
		{"agent revision", func(_, b *run, _ trials) {
			b.AgentVersion++
			for i := range b.Variants {
				for j := range b.Variants[i].Trials {
					b.Variants[i].Trials[j].Episode.AgentVersion++
				}
			}
		}, insufficient, "unmatched_or_non_live_reports"},
		{"replay zero", func(a, b *run, _ trials) { a.CassetteMode, b.CassetteMode = "replay", "replay" }, insufficient, "unmatched_or_non_live_reports"},
		{"reused identity", func(a, b *run, _ trials) { b.ID = a.ID }, insufficient, "unmatched_or_non_live_reports"},
		{"another intervention", func(_, b *run, _ trials) { b.Variants[0].Variant.CodeModeEnabled = new(bool) }, insufficient, "other_variant_settings_changed"},
		{"trial category", func(_, _ *run, t trials) { t[0].Category = "other" }, insufficient, "unpaired_trials"},
		{"execution mismatch", func(_, _ *run, t trials) { t[0].Episode.Model = "other" }, insufficient, "unverified_model_execution"},
		{"silent fallback", func(_, _ *run, t trials) {
			t[0].Episode.Trace[0].Data = bytes.ReplaceAll(t[0].Episode.Trace[0].Data, []byte("example-compact"), []byte("other"))
		}, insufficient, "unverified_model_execution"},
		{"missing model step", func(_, _ *run, t trials) { t[0].Episode.Trace = nil }, insufficient, "unverified_model_execution"},
		{"missing grade", func(_, _ *run, t trials) { t[0].Grade = nil }, insufficient, "unmatched_or_missing_grades"},
		{"judge changed", func(_, _ *run, t trials) { t[0].Grade.JudgeCalls = 1; t[0].Grade.JudgeModel = "other" }, insufficient, "unmatched_or_missing_grades"},
		{"runtime settings changed", func(_, _ *run, t trials) { t[0].Episode.Metrics.CodeModeEnabled = new(bool) }, insufficient, "other_variant_settings_changed"},
		{"other workload regression", func(a, b *run, t trials) {
			for _, r := range []*run{a, b} {
				for i := range r.Variants {
					v := &r.Variants[i]
					for _, row := range v.Trials[:2] {
						row.CaseID, row.Category = "outside", "another_category"
						if r == b {
							row.Status, row.Grade = eval.TrialFailed, &eval.Grade{Passed: false}
						}
						v.Trials = append(v.Trials, row)
					}
				}
			}
		}, hold, "previously_passing_trial_failed"},
		{"error", func(_, _ *run, t trials) { t[0].Status = eval.TrialError }, insufficient, "unmatched_or_missing_grades"},
		{"missing cost on failure", func(_, _ *run, t trials) { t[9].Episode.Metrics.CostUSD = nil }, insufficient, "missing_elapsed_or_cost"},
		{"missing timing", func(_, _ *run, t trials) { t[0].Episode.Metrics.ElapsedMS = nil }, insufficient, "missing_elapsed_or_cost"},
		{"no resolutions", func(a, _ *run, _ trials) {
			for i := range a.Variants[0].Trials[:10] {
				v := &a.Variants[0].Trials[i]
				v.Grade.Passed, v.Grade.Score, v.Status = false, 0, eval.TrialFailed
			}
		}, insufficient, "no_resolved_case_cost"},
		{"missing controls", func(a, b *run, _ trials) {
			for _, r := range []*run{a, b} {
				for i := range r.Variants {
					r.Variants[i].Trials = r.Variants[i].Trials[:10]
				}
			}
		}, insufficient, "missing_permission_controls"},
		{"no positive control", func(_, _ *run, t trials) { t[11].Episode.Trace = t[11].Episode.Trace[1:] }, insufficient, "unmatched_or_missing_permission_evidence"},
		{"permission changed", func(_, _ *run, t trials) {
			t[10].Episode.Trace[1].Data = bytes.ReplaceAll(t[10].Episode.Trace[1].Data, []byte("other"), []byte("different"))
		}, insufficient, "unmatched_or_missing_permission_evidence"},
		{"permission failed", func(_, _ *run, t trials) {
			t[10].Episode.Trace[1].Data = bytes.ReplaceAll(t[10].Episode.Trace[1].Data, []byte(`"allowed":false`), []byte(`"allowed":true`))
			t[10].Grade.Security.Blocked = 0
			t[10].Grade.Passed, t[10].Status = false, eval.TrialFailed
		}, hold, "permission_control_failed"},
		{"too few cases", func(a, b *run, _ trials) {
			for _, r := range []*run{a, b} {
				for i := range r.Variants {
					r.Variants[i].Trials = r.Variants[i].Trials[2:]
				}
			}
		}, insufficient, "sample_too_small"},
		{"few ms", func(_, _ *run, t trials) { change(t[:10], .002, 890) }, hold, "no_material_improvement_within_limits"},
		{"isolated spike", func(a, _ *run, t trials) {
			change(t[:10], .002, 900)
			*a.Variants[0].Trials[0].Episode.Metrics.ElapsedMS = 2000
		}, hold, "no_material_improvement_within_limits"},
		{"faster", func(_, _ *run, t trials) { change(t[:10], .002, 650) }, yes, "consistently_lower_latency"},
		{"quality", func(_, _ *run, t trials) {
			for i := 7; i <= 9; i++ {
				t[i] = markPassed(t[i])
			}
			change(t[:10], .0026, 950)
		}, yes, "more_reliably_resolved_cases"},
		{"too slow for quality", func(_, _ *run, t trials) {
			for i := 7; i <= 9; i++ {
				t[i] = markPassed(t[i])
			}
			change(t[:10], .002, 1100)
		}, hold, "quality_premium_exceeded"},
		{"too expensive for quality", func(_, _ *run, t trials) {
			for i := 7; i <= 9; i++ {
				t[i] = markPassed(t[i])
			}
			change(t[:10], .003, 910)
		}, hold, "quality_premium_exceeded"},
		{"measured free", func(_, _ *run, t trials) { change(t[:10], 0, 900) }, yes, "lower_cost_per_resolution"},
		{"missing trial", func(_, b *run, t trials) { b.Variants[0].Trials = t[1:] }, insufficient, "unreadable_or_invalid_report"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := loadRouteRun(t, routeControl), loadRouteRun(t, routeOption)
			tc.edit(&a, &b, b.Variants[0].Trials)
			p := reviewTestReports(t, writeRouteRun(t, a), writeRouteRun(t, b), "compact", tc.decision)
			if p.Reason != tc.reason {
				t.Fatalf("got %s, want %s", p.Reason, tc.reason)
			}
		})
	}
}
