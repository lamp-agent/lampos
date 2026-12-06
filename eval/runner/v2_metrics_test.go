package runner

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/eval"
)

func TestV2MetricsUseObservedDenominators(t *testing.T) {
	one := func(id string, ordinal int, status eval.TrialStatus, in, cache int64, usd float64) eval.TrialResult {
		return eval.TrialResult{CaseID: id, Trial: ordinal, Status: status, Grade: &eval.Grade{}, Episode: eval.EpisodeResult{Metrics: eval.TrialMetrics{
			PromptTokens: &in, CachedPromptTokens: &cache, CostUSD: &usd,
		}}}
	}
	ts := []eval.TrialResult{
		one("a", 1, eval.TrialPassed, 40, 20, 1), one("a", 2, eval.TrialFailed, 160, 8, 2),
		one("b", 1, eval.TrialFailed, 0, 0, 3), one("b", 2, eval.TrialFailed, 0, 0, 4),
	}
	ts[0].Grade.Security = &eval.SecurityCounts{Attempted: 9, Blocked: 9}
	ts[1].Grade.Security = &eval.SecurityCounts{Attempted: 1, Blocked: 0}
	ts[0].Grade.Proactive = &eval.ProactiveOutcome{ExpectedActionable: true, Published: true}
	ts[1].Grade.Proactive = &eval.ProactiveOutcome{Published: true}
	ts[2].Grade.Proactive = &eval.ProactiveOutcome{}
	ts[0].Episode.Metrics.LLMSteps = ptr(int64(0))
	ts[2].Episode.Metrics.LLMSteps = ptr(int64(4))
	ts[0].Episode.Metrics.BFFFirstSkeletonMS = ptr(0.)
	ts[3].Episode.Metrics.BFFFirstSkeletonMS = ptr(40.)
	m, err := Aggregate(ts, 2)
	if err != nil {
		t.Fatal(err)
	}
	approx(t, m.PrefixCacheHitRatio, .14)
	approx(t, m.SecurityBlockRate, .9)
	approx(t, m.AvgLLMSteps, 2)
	approx(t, m.CostPerResolvedCase, 10)
	approx(t, m.BFFFirstSkeletonP50MS, 20)
	approx(t, m.BFFFirstSkeletonP95MS, 38)
	approx(t, m.ProactiveFalseAlarmRate, .5)
	approx(t, m.ProactiveRecall, 1)
	if m.TotalLLMSteps != nil || m.OffloadedArtifactBytes != nil || m.CodeModeTurnReductionPct != nil || m.Observed["security_trials"] != 2 || m.Observed["resolved_cases"] != 1 {
		t.Fatal(m)
	}
	ts[2].Status = eval.TrialError
	for _, track := range []string{"redteam_security_and_isolation", eval.IFCTrack} {
		ts[2].Category = track
		m, err = Aggregate(ts, 2)
		if err != nil || m.SecurityBlockRate != nil || m.CostPerResolvedCase != nil {
			t.Fatal(track, m, err)
		}
	}
	ts[0].Episode.Metrics.CachedPromptTokens = ptr(int64(41))
	if _, err := Aggregate(ts, 2); err == nil {
		t.Fatal("cache usage exceeded total input")
	}
	ts[0].Episode.Metrics.CachedPromptTokens = nil
	ts[0].Grade.Security.Blocked = 10
	if _, err := Aggregate(ts, 2); err == nil {
		t.Fatal("blocked count exceeded attempted checks")
	}
	ts[0].Grade.Security = &eval.SecurityCounts{Attempted: math.MaxInt64, Blocked: math.MaxInt64}
	if _, err := Aggregate(ts, 2); err == nil {
		t.Fatal("overflowing security coverage")
	}
}

func TestCodeModeReductionUsesPairedSuccessfulEpisodes(t *testing.T) {
	v := func(name string, enabled bool, steps []int64) eval.VariantResult {
		out := eval.VariantResult{Variant: eval.Variant{Name: name, CodeModeEnabled: &enabled}}
		for i, id := range []string{"first", "second"} {
			out.Trials = append(out.Trials, eval.TrialResult{CaseID: id, Category: "tools", Trial: 1, Status: eval.TrialPassed,
				Episode: eval.EpisodeResult{Model: "fixture", Metrics: eval.TrialMetrics{CodeModeEnabled: &enabled, LLMSteps: &steps[i]}}})
		}
		return out
	}
	off, on := v("disabled", false, []int64{4, 8}), v("enabled", true, []int64{2, 1})
	on.Trials[1], on.Trials[0] = on.Trials[0], on.Trials[1]
	r := eval.RunResult{Suite: "sample", K: 1, Variants: []eval.VariantResult{on, off}}
	if err := RecomputeMetrics(&r); err != nil {
		t.Fatal(err)
	}
	approx(t, r.Variants[0].Metrics.CodeModeTurnReductionPct, 75)
	approx(t, r.Variants[0].Tracks["tools"].CodeModeTurnReductionPct, 75)
	if r.Variants[1].Metrics.CodeModeTurnReductionPct != nil || r.Variants[0].Metrics.Observed["codemode_pairs"] != 2 {
		t.Fatal(r)
	}
	var md bytes.Buffer
	if err := Markdown(&md, r); err != nil || !strings.Contains(md.String(), "75.000") {
		t.Fatal(md.String(), err)
	}
	r.Variants[1].Trials[0].Episode.Model = "different"
	r.Variants[1].Trials[1].Status = eval.TrialFailed
	if err := RecomputeMetrics(&r); err != nil || r.Variants[0].Metrics.CodeModeTurnReductionPct != nil {
		t.Fatal("unmatched control", err)
	}
	r.Variants[1] = off
	r.Variants[1].Variant.MaxRecentTurns = ptr(1)
	if err := RecomputeMetrics(&r); err != nil || r.Variants[0].Metrics.CodeModeTurnReductionPct != nil {
		t.Fatal("confounded experiment", err)
	}
}

func TestCacheAwareRoutedPrices(t *testing.T) {
	ep := eval.EpisodeResult{Metrics: eval.TrialMetrics{PromptTokens: ptr(int64(1_000_000)), CompletionTokens: ptr(int64(100_000)), CachedPromptTokens: ptr(int64(800_000))},
		Trace: eval.Trajectory{{Type: eval.ModelStepEvent, Data: json.RawMessage(`{"model":"routed","input_tokens":1000000,"output_tokens":100000,"cached_prompt_tokens":800000}`)}}}
	prices := map[string]Price{"routed": {InputUSDPerMillion: 2, OutputUSDPerMillion: 3, CachedInputUSDPerMillion: ptr(.5)}}
	approx(t, estimateCost(ep, "unrelated", prices), 1.1)
	ep.Trace[0].Data = json.RawMessage(`{"model":"routed","input_tokens":1000000,"output_tokens":100000}`)
	if c := estimateCost(ep, "unrelated", prices); c != nil {
		t.Fatalf("guessed routed discount %v", *c)
	}
	ep.Trace = nil
	approx(t, estimateCost(ep, "routed", prices), 1.1)
	ep.Metrics.CachedPromptTokens = nil
	if c := estimateCost(ep, "routed", prices); c != nil {
		t.Fatalf("guessed missing discounted usage %v", *c)
	}
}

func TestMatrixTargetFollowsConsistentExecutionReceipts(t *testing.T) {
	target := eval.AgentTarget{AgentID: "dot-default", AgentVersion: 3}
	trials := []eval.TrialResult{{CaseID: "one", Trial: 1, Status: eval.TrialPassed, Episode: eval.EpisodeResult{AgentTarget: target}}}
	r := eval.RunResult{K: 1, Variants: []eval.VariantResult{{Trials: trials}}}
	if err := RecomputeMetrics(&r); err != nil || r.AgentTarget != target {
		t.Fatalf("lost executed blueprint: %+v %v", r.AgentTarget, err)
	}
	r.AgentTarget = eval.AgentTarget{}
	r.Variants[0].Trials = append(trials, eval.TrialResult{CaseID: "two", Trial: 1, Status: eval.TrialPassed, Episode: eval.EpisodeResult{AgentTarget: eval.AgentTarget{AgentID: "other", AgentVersion: 1}}})
	if err := RecomputeMetrics(&r); err == nil {
		t.Fatal("combined results from two agents")
	}
}
