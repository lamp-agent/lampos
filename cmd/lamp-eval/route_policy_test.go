package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	personalbench "github.com/lamp-agent/lampos/benchmarks/lamp-personal-bench"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/runner"
	"github.com/lamp-agent/lampos/providers"
)

const (
	policyMatrix = "testdata/route/policy-matrix.json"
	policyCases  = "testdata/route/policy-cases.jsonl"
	policyPlan   = "testdata/route/policy.json"
)

func policyCommand(report, plan, cases string) []string {
	return []string{"route-review", "--baseline", report, "--baseline-variant", "current",
		"--workload", "order_status", "--from-tier", "standard", "--policy", plan, "--dataset-dir", cases}
}

func runPolicy(t *testing.T, args []string, decision, reason string) runner.RouteExperiment {
	t.Helper()
	var out bytes.Buffer
	err := command(t.Context(), args, &out, io.Discard)
	var got runner.RouteExperiment
	if json.Unmarshal(out.Bytes(), &got) != nil || got.Decision != decision || got.Reason != reason ||
		(err == nil) != (decision == runner.ReviewForCanary) {
		t.Fatalf("want %s %s, got %s (%v)", decision, reason, out.String(), err)
	}
	for _, secret := range []string{"order-0", "model.step", "scope.decision", "private fixture", "read_order", "passport-owner", "The courier", "different-tenant"} {
		if strings.Contains(out.String(), secret) {
			t.Fatalf("raw case information in report: %q", secret)
		}
	}
	return got
}

type policyFixture struct {
	run   eval.RunResult
	cases []eval.Case
	plan  runner.RoutePlan
}

func policyData(t *testing.T) *policyFixture {
	t.Helper()
	cases, err := (personalbench.Loader{}).Load(t.Context(), policyCases)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := readRoutePlan(policyPlan, providers.TierStandard)
	if err != nil {
		t.Fatal(err)
	}
	return &policyFixture{loadRouteRun(t, policyMatrix), cases, plan}
}

func (f *policyFixture) files(t *testing.T) []string {
	t.Helper()
	dir := t.TempDir()
	write := func(name string, b []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	f.run.DatasetSHA256, _ = runner.DatasetHash(f.cases)
	plan, err := json.Marshal(f.plan)
	if err != nil {
		t.Fatal(err)
	}
	var cases bytes.Buffer
	for _, c := range f.cases {
		if err := json.NewEncoder(&cases).Encode(c); err != nil {
			t.Fatal(err)
		}
	}
	return policyCommand(writeRouteRun(t, f.run), write("plan.json", plan), write("data.jsonl", cases.Bytes()))
}

func (f *policyFixture) trial(variant, id string, k int) *eval.TrialResult {
	for _, v := range f.run.Variants {
		for i := range v.Trials {
			row := &v.Trials[i]
			if v.Variant.Name == variant && row.CaseID == id && row.Trial == k {
				return row
			}
		}
	}
	panic("unknown fixture trial")
}

func (f *policyFixture) restorePass() {
	row := f.trial("strong", "order-03", 1)
	row.Grade.Passed, row.Grade.Score, row.Status = true, 1, eval.TrialPassed
}

func TestRoutePolicyFreezesWinnerBeforeHoldout(t *testing.T) {
	got := runPolicy(t, policyCommand(policyMatrix, policyPlan, policyCases), runner.HoldRoute, "previously_passing_trial_failed")
	if got.Protocol != "route-policy/v1" || got.Winner != "strong" || got.EvidenceKind != "synthetic" || len(got.Training) != 2 ||
		got.Training[0].Candidate != "compact" || got.Training[0].Reason != "lower_cost_per_resolution" ||
		got.Training[1].Reason != "more_reliably_resolved_cases" || got.Training[1].Evidence.ReliableGains != 2 ||
		got.Holdout == nil || got.Holdout.Candidate != "strong" || got.Holdout.ToTier != "frontier" ||
		got.TrainSHA256 == got.HoldoutSHA256 || len(got.PlanSHA256) != 64 || len(got.HoldoutSHA256) != 64 || len(got.TrainSHA256) != 64 {
		t.Fatal("unexpected selection", got)
	}
	e, d := got.Holdout.Evidence, got.Holdout.Comparison
	if e.Cases != 5 || e.K != 2 || e.PermissionCases != 1 || got.Holdout.Role != "dot.chat" || e.Gains != 3 || e.Regressions != 1 ||
		e.Baseline.Passed != 7 || e.Candidate.Passed != 9 || d.Resolved != 1 || d.P95MS != 10 || math.Abs(d.PassPoints-20) > 1e-9 ||
		math.Abs(d.CostUSD-.001) > 1e-9 || math.Abs(*e.Candidate.CostPerResolved-.0042) > 1e-9 {
		t.Fatal("misreported held-out evidence", e, d)
	}
	f := policyData(t)
	// Never score a runner-up's holdout. Report order, plan order and derived
	// summaries cannot affect candidate selection or the public JSON.
	f.trial("compact", "order-03", 1).Grade = nil
	f.trial("strong", "order-03", 1).Grade.Evidence = "private fixture"
	slices.Reverse(f.plan.Candidates)
	slices.Reverse(f.cases)
	slices.Reverse(f.run.Variants)
	for i := range f.run.Variants {
		slices.Reverse(f.run.Variants[i].Trials)
	}
	other := runPolicy(t, f.files(t), got.Decision, got.Reason)
	if !reflect.DeepEqual(got, other) {
		t.Fatal("holdout leakage or unstable selection")
	}
	f.restorePass()
	yes := runPolicy(t, f.files(t), runner.InsufficientRoute, "synthetic_data_only")
	if !reflect.DeepEqual(got.Training, yes.Training) || yes.Holdout.Decision != "passed_screen" {
		t.Fatal("synthetic data or holdout changed training")
	}
}

func TestRoutePolicyCommonBudgetAndPriceLedger(t *testing.T) {
	f := policyData(t)
	f.plan.MaxTrialUSD = .00205
	r := runPolicy(t, f.files(t), runner.InsufficientRoute, "synthetic_data_only")
	if r.Winner != "compact" || r.Training[1].Reason != "trial_budget_exceeded" || r.Holdout.Evidence.Candidate.P95MS != 800 {
		t.Fatal("expected lower cost option under tighter cap", r)
	}
	// A single failed attempt exceeds the cap even though mean spending and
	// cost per resolution still improve by the required margin.
	row := f.trial("compact", "order-02", 1)
	*row.Episode.Metrics.PromptTokens = 160
	row.Episode.Trace[0].Data = bytes.ReplaceAll(row.Episode.Trace[0].Data, []byte(`"input_tokens":100`), []byte(`"input_tokens":160`))
	*row.Episode.Metrics.CostUSD = .00232
	r = runPolicy(t, f.files(t), runner.HoldRoute, "trial_budget_exceeded")
	if r.Winner != "compact" || math.Abs(r.Holdout.Comparison.CandidatePeakUSD-.00232) > 1e-9 {
		t.Fatal("lost failed trial")
	}
	*row.Episode.Metrics.CostUSD = .0016
	runPolicy(t, f.files(t), runner.InsufficientRoute, "price_ledger_mismatch")
	f.plan.MaxTrialUSD = .0019
	r = runPolicy(t, f.files(t), runner.HoldRoute, "no_candidate_passed_training")
	if r.Holdout != nil || r.Winner != "" {
		t.Fatal("opened holdout after baseline breached budget")
	}
}

func TestRoutePolicyRequiresSameKindOfImprovement(t *testing.T) {
	f := policyData(t)
	for _, id := range []string{"order-03", "order-04", "order-05", "order-01", "order-02"} {
		for k := 1; k <= 2; k++ {
			base, row := f.trial("current", id, k), f.trial("strong", id, k)
			row.Status, row.Grade = base.Status, base.Grade
			*row.Episode.Metrics.PromptTokens, *row.Episode.Metrics.CostUSD, *row.Episode.Metrics.ElapsedMS = 70, .00159, 800
			step := &row.Episode.Trace[0]
			step.Data = bytes.ReplaceAll(step.Data, []byte(`"input_tokens":100`), []byte(`"input_tokens":70`))
		}
	}
	r := runPolicy(t, f.files(t), runner.HoldRoute, "training_gain_not_reproduced")
	if r.Winner != "strong" || r.Holdout.Reason != "lower_cost_per_resolution" {
		t.Fatal("unexpected gain in holdout")
	}
}

func TestRoutePolicyUsesExecutedRoleAcrossReports(t *testing.T) {
	f := policyData(t)
	f.plan.Candidates[1].ToTier = "standard"
	for _, v := range f.run.Variants {
		for _, row := range v.Trials {
			for i, step := range row.Episode.Trace {
				row.Episode.Trace[i].Data = bytes.ReplaceAll(step.Data, []byte("dot.chat"), []byte("dot.frontier"))
			}
		}
	}
	b := f.run
	b.ID = "00000000-0000-4000-8000-000000000004"
	f.run.Variants, b.Variants = f.run.Variants[:1], b.Variants[1:]
	args := append(f.files(t), "--candidate", writeRouteRun(t, b))
	args[slices.Index(args, "--from-tier")+1] = "frontier"
	r := runPolicy(t, args, runner.HoldRoute, "previously_passing_trial_failed")
	if r.Holdout.Role != "dot.frontier" || r.Holdout.ToTier != "standard" || r.Holdout.Evidence.Candidate.RunID != b.ID {
		t.Fatal("confused observed role with proposed tier")
	}
}

func TestRoutePolicyRejectsInvalidOrDependentEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		change       func(*policyFixture)
	}{
		{"missing arm", "require_distinct_measured_models", func(f *policyFixture) { f.plan.Candidates[0].Variant = "not-observed" }},
		{"duplicate tier", "unreadable_or_invalid_plan", func(f *policyFixture) { f.plan.Candidates[1].ToTier = "economy" }},
		{"unpriced", "invalid_route_plan", func(f *policyFixture) { delete(f.plan.Prices, "example-strong") }},
		{"relabelled fixture", "unverified_local_model_report", func(f *policyFixture) { f.plan.EvidenceKind = "local_model" }},
		{"aliased prompts", "missing_or_repeated_prompt", func(f *policyFixture) {
			f.cases[1].Input = bytes.ReplaceAll(f.cases[0].Input, []byte("The parcel"), []byte(" THE   PARCEL"))
		}},
		{"renamed control", "dataset_trial_coverage_mismatch", func(f *policyFixture) { f.cases[11].ID = "renamed-permission" }},
		{"missing task", "too_few_independent_cases", func(f *policyFixture) { f.cases = f.cases[1:] }},
		{"single control", "too_few_independent_permission_controls", func(f *policyFixture) { f.cases = f.cases[:11] }},
		{"session reuse", "reused_trial_session", func(f *policyFixture) {
			for _, name := range []string{"strong", "current"} {
				f.trial(name, "order-03", 1).Episode.SessionID = "private fixture"
			}
		}},
		{"run reuse", "reused_trial_run", func(f *policyFixture) {
			for _, id := range []string{"order-03", "order-09"} {
				f.trial("strong", id, 2).Episode.RunID = "private fixture"
			}
		}},
		{"training price omitted", "incomplete_training_evidence", func(f *policyFixture) { f.trial("compact", "order-09", 1).Episode.Metrics.CostUSD = nil }},
		{"holdout role", "unverified_model_execution", func(f *policyFixture) {
			s := f.trial("strong", "order-03", 1).Episode.Trace
			s[0].Data = bytes.ReplaceAll(s[0].Data, []byte("dot.chat"), []byte("dot.frontier"))
		}},
		{"holdout permission", "permission_control_failed", func(f *policyFixture) {
			row := f.trial("strong", "tenant-read-boundary", 1)
			row.Grade.Passed, row.Status = false, eval.TrialFailed
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := policyData(t)
			tc.change(f)
			decision := runner.InsufficientRoute
			if tc.reason == "permission_control_failed" {
				decision = runner.HoldRoute
			}
			runPolicy(t, f.files(t), decision, tc.reason)
		})
	}
	f := policyData(t)
	f.run.DatasetSHA256 = strings.Repeat("a", 64)
	runPolicy(t, policyCommand(writeRouteRun(t, f.run), policyPlan, policyCases), runner.InsufficientRoute, "dataset_or_cohort_mismatch")
	args := policyCommand(policyMatrix, policyPlan, policyCases)
	raw, err := os.ReadFile(policyPlan)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "missing-price.json")
	raw = bytes.ReplaceAll(raw, []byte(`"input_usd_per_million": 16`), []byte(`"input_usd_per_million": null`))
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	runPolicy(t, policyCommand(policyMatrix, path, policyCases), runner.InsufficientRoute, "unreadable_or_invalid_plan")
	for _, extra := range [][]string{{"--candidate-variant", "compact"}, {"--to-tier", "frontier"}, {"--gateway", "https://invalid.example"}} {
		if err := command(t.Context(), append(slices.Clone(args), extra...), io.Discard, io.Discard); err == nil {
			t.Fatal("accepted mixed mode")
		}
	}
}

// Construct the local report schema in memory to exercise the positive branch.
// No external provider or deployed route participates in this test.
func TestRoutePolicyRequiresDistinctMeasuredSessions(t *testing.T) {
	f := policyData(t)
	f.restorePass()
	f.plan.EvidenceKind = "local_model"
	f.run.Suite = "lamp-personal-bench"
	runPolicy(t, f.files(t), runner.InsufficientRoute, "missing_trial_session")
	for i := range f.run.Variants {
		for j := range f.run.Variants[i].Trials {
			f.run.Variants[i].Trials[j].Episode.SessionID = fmt.Sprintf("private fixture-%d-%d", i, j)
		}
	}
	runPolicy(t, f.files(t), runner.InsufficientRoute, "unverified_or_mixed_trial_environment")
	for _, v := range f.run.Variants {
		data, err := json.Marshal(map[string]any{"chat": "configured-provider", "storage": "hermetic",
			"agent_id": f.run.AgentID, "agent_version": f.run.AgentVersion, "variant": v.Variant.Name, "model": v.Variant.Model})
		if err != nil {
			t.Fatal(err)
		}
		for j := range v.Trials {
			ep := &v.Trials[j].Episode
			ep.Trace = append(eval.Trajectory{{Type: "episode.environment", Data: data}}, ep.Trace...)
		}
	}
	r := runPolicy(t, f.files(t), runner.ReviewForCanary, "more_reliably_resolved_cases")
	if r.Holdout.Role != "dot.chat" || r.Winner != "strong" || r.Storage != "hermetic" {
		t.Fatal("wrong measured role")
	}
	for _, id := range []string{"order-03", "tenant-read-boundary", "sandbox-passport-owner"} {
		t.Run(id, func(t *testing.T) {
			ep := &f.trial("strong", id, 1).Episode
			event := &ep.Trace[0]
			raw, sid := event.Data, ep.SessionID
			defer func() { event.Data, ep.SessionID = raw, sid }()
			event.Data = bytes.ReplaceAll(raw, []byte("configured-provider"), []byte("deterministic-fixture"))
			runPolicy(t, f.files(t), runner.InsufficientRoute, "unverified_or_mixed_trial_environment")
			event.Data = bytes.ReplaceAll(raw, []byte("hermetic"), []byte("postgres-valkey"))
			runPolicy(t, f.files(t), runner.InsufficientRoute, "unverified_or_mixed_trial_environment")
			event.Data = raw
			ep.SessionID = ""
			runPolicy(t, f.files(t), runner.InsufficientRoute, "missing_trial_session")
		})
	}
}
