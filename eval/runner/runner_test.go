package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/providers"
)

type loader []eval.Case

func (l loader) Load(context.Context, string) ([]eval.Case, error) { return l, nil }

type driverFunc func(context.Context, eval.EpisodeRequest) (eval.EpisodeResult, error)

func (d driverFunc) RunEpisode(c context.Context, r eval.EpisodeRequest) (eval.EpisodeResult, error) {
	return d(c, r)
}

func TestReportElapsedIntervalAndSeparateJudgeBudget(t *testing.T) {
	var began time.Time
	var observed time.Duration
	d := driverFunc(func(context.Context, eval.EpisodeRequest) (eval.EpisodeResult, error) {
		began = time.Now()
		return eval.EpisodeResult{Model: "candidate", Metrics: eval.TrialMetrics{PromptTokens: ptr(int64(1_000_000)), CompletionTokens: ptr(int64(0))}}, nil
	})
	g := graderFunc(func(context.Context, eval.Case, eval.EpisodeResult) (eval.Grade, error) {
		observed = time.Since(began)
		return eval.Grade{Passed: true, Score: 1, JudgeModel: "judge", JudgeCalls: 1, Usage: &providers.Usage{InputTokens: 3_000_000, OutputTokens: 10, TotalTokens: 3_000_010}}, nil
	})
	r, err := Run(t.Context(), Options{Suite: "fixture", Prices: map[string]Price{"candidate": {InputUSDPerMillion: 1}, "judge": {InputUSDPerMillion: 100}}}, loader{{ID: "case", Input: json.RawMessage(`{}`)}}, d, g)
	if err != nil {
		t.Fatal(err)
	}
	if r.StartedAt.Location() != time.UTC || r.FinishedAt.Location() != time.UTC || r.FinishedAt.Sub(r.StartedAt) < observed {
		t.Fatal(r.StartedAt, r.FinishedAt, observed)
	}
	v := r.Variants[0]
	if *v.Metrics.TotalPromptTokens != 1_000_000 || v.Trials[0].Grade.Usage.InputTokens != 3_000_000 {
		t.Fatal(v)
	}
	approx(t, v.Metrics.TotalCostUSD, 1)
}

type graderFunc func(context.Context, eval.Case, eval.EpisodeResult) (eval.Grade, error)

func (g graderFunc) GradeEpisode(c context.Context, k eval.Case, r eval.EpisodeResult) (eval.Grade, error) {
	return g(c, k, r)
}
func ptr[T any](x T) *T { return &x }
func approx(t *testing.T, p *float64, x float64) {
	t.Helper()
	if p == nil || math.Abs(*p-x) > 1e-12 {
		t.Fatalf("got %v want %v", p, x)
	}
}
func TestEmpiricalRepeatedTrialsAndCoverage(t *testing.T) {
	var ts []eval.TrialResult
	add := func(id string, s ...eval.TrialStatus) {
		for i, status := range s {
			ts = append(ts, eval.TrialResult{CaseID: id, Trial: i + 1, Status: status})
		}
	}
	P, F, E := eval.TrialPassed, eval.TrialFailed, eval.TrialError
	add("two-of-three", P, F, P)
	m, err := Aggregate(ts, 3)
	if err != nil {
		t.Fatal(err)
	}
	approx(t, m.PassAt1, 2.0/3)
	approx(t, m.PassAtK, 1)
	approx(t, m.PassHatK, 0)
	add("all", P, P, P)
	add("none", F, F, F)
	add("broken", E, P, P)
	m, err = Aggregate(ts, 3)
	if err != nil {
		t.Fatal(err)
	}
	approx(t, m.PassAt1, 5.0/9)
	approx(t, m.PassAtK, 2.0/3)
	approx(t, m.PassHatK, 1.0/3)
	if m.ScoredCases != 3 || m.Cases != 4 || m.Errors != 1 || m.Passed != 7 || m.Failed != 4 {
		t.Fatal(m)
	}
	if _, err := Aggregate(append(ts, ts[0]), 3); err == nil {
		t.Fatal("duplicate trial accepted")
	}
	m, err = Aggregate(ts[len(ts)-3:], 3)
	if err != nil || m.PassAt1 != nil || m.PassHatK != nil {
		t.Fatal(m, err)
	}
}
func TestTelemetryPercentilesAndMissing(t *testing.T) {
	var ts []eval.TrialResult
	for i, v := range []float64{100, 0, 50} {
		ts = append(ts, eval.TrialResult{CaseID: "x", Trial: i + 1, Status: eval.TrialPassed, Episode: eval.EpisodeResult{Metrics: eval.TrialMetrics{PromptTokens: ptr(int64(i)), CompletionTokens: ptr(int64(2)), LLMSteps: ptr(int64(0)), TTFTMS: ptr(v), CostUSD: ptr(0.)}}})
	}
	ts[1].Episode.Metrics.PromptTokens = nil
	m, err := Aggregate(ts, 3)
	if err != nil {
		t.Fatal(err)
	}
	approx(t, m.TTFTP50MS, 50)
	approx(t, m.TTFTP95MS, 95)
	approx(t, m.AvgTokens, 3)
	approx(t, m.TotalCostUSD, 0)
	if m.TTFAP50MS != nil || m.TotalPromptTokens != nil || m.OffloadedArtifactBytes != nil || *m.TotalLLMSteps != 0 || *m.TotalCompletionTokens != 6 || m.Observed["prompt_tokens"] != 2 || m.Observed["ttfa_ms"] != 0 {
		t.Fatal(m)
	}
	ts[0].Episode.Metrics.CostUSD = ptr(math.NaN())
	if _, err := Aggregate(ts, 3); err == nil {
		t.Fatal("accepted NaN")
	}
	ts[0].Episode.Metrics.CostUSD = nil
	ts[0].Episode.Metrics.PromptTokens = ptr(int64(math.MaxInt64))
	if _, err := Aggregate(ts, 3); err == nil {
		t.Fatal("accepted overflowing total")
	}
}
func TestWorkerBoundIsolationAndStableOrder(t *testing.T) {
	cases := loader{{ID: "z", Input: json.RawMessage(`"input"`), Expected: json.RawMessage(`"secret"`)}, {ID: "a", Input: json.RawMessage(`"input"`), Expected: json.RawMessage(`"secret"`)}}
	abl, _ := NamedVariant("codemode-off")
	opt := Options{Suite: "fixture", K: 3, Concurrency: 2, Variants: []eval.Variant{abl, {Name: "base"}}, Prices: map[string]Price{"model": {InputUSDPerMillion: 2, OutputUSDPerMillion: 4}}}
	var active, peak, finished, graded atomic.Int32
	ready := make(chan struct{}, 2)
	release := make(chan struct{})
	driver := driverFunc(func(ctx context.Context, r eval.EpisodeRequest) (eval.EpisodeResult, error) {
		n := active.Add(1)
		defer active.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		select {
		case ready <- struct{}{}:
		default:
		}
		select {
		case <-ctx.Done():
			return eval.EpisodeResult{}, ctx.Err()
		case <-release:
		}
		if string(r.Input) != `"input"` {
			return eval.EpisodeResult{}, errors.New("input shared or contains oracle")
		}
		r.Input[1] = 'X'
		if r.Variant.CodeModeEnabled != nil {
			if *r.Variant.CodeModeEnabled {
				return eval.EpisodeResult{}, errors.New("variant shared")
			}
			*r.Variant.CodeModeEnabled = true
		}
		res := eval.EpisodeResult{Model: "model", Output: json.RawMessage(`1`), Metrics: eval.TrialMetrics{PromptTokens: ptr(int64(1_000_000)), CompletionTokens: ptr(int64(500_000))}, Cleanup: func(c context.Context) error {
			if _, ok := c.Deadline(); !ok {
				return errors.New("missing cleanup deadline")
			}
			finished.Add(1)
			return nil
		}}
		if r.CaseID == "a" && r.Trial == 1 {
			return res, errors.New("fixture unavailable")
		}
		if r.Trial == 3 {
			res.Output = json.RawMessage(`0`)
		}
		return res, nil
	})
	grade := graderFunc(func(_ context.Context, c eval.Case, r eval.EpisodeResult) (eval.Grade, error) {
		if string(c.Expected) != `"secret"` || string(c.Input) != `"input"` {
			return eval.Grade{}, errors.New("mutated oracle")
		}
		c.Expected[1] = 'x'
		graded.Add(1)
		return eval.Grade{Passed: string(r.Output) == "1"}, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	type result struct {
		r   eval.RunResult
		err error
	}
	done := make(chan result, 1)
	go func() { r, err := Run(ctx, opt, cases, driver, grade); done <- result{r, err} }()
	for range 2 {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(release)
	got := <-done
	if got.err != nil {
		t.Fatal(got.err)
	}
	r := got.r
	if got := peak.Load(); got != 2 || graded.Load() != 10 || finished.Load() != 12 {
		t.Fatal(got, graded.Load(), finished.Load())
	}
	if r.Source != "local_runner" || !regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$`).MatchString(r.ID) {
		t.Fatal(r.ID, r.Source)
	}
	for i, v := range r.Variants {
		if v.Variant.Name != opt.Variants[i].Name || (i == 0 && *v.Variant.CodeModeEnabled) {
			t.Fatal(v.Variant)
		}
		for j, tr := range v.Trials {
			if tr.CaseID != cases[j/3].ID || tr.Trial != j%3+1 || tr.Episode.Cleanup != nil {
				t.Fatal(tr)
			}
			approx(t, tr.Episode.Metrics.CostUSD, 4)
		}
		approx(t, v.Metrics.PassAt1, 2.0/3)
		if v.Metrics.Errors != 1 || v.Metrics.Failed != 2 || v.Metrics.Passed != 3 {
			t.Fatal(v.Metrics)
		}
	}
}
func TestCleanupFollowsGradingEvenOnFailures(t *testing.T) {
	for _, mode := range []string{"grade error", "cleanup error", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stage := 0
			d := driverFunc(func(context.Context, eval.EpisodeRequest) (eval.EpisodeResult, error) {
				return eval.EpisodeResult{Cleanup: func(clean context.Context) error {
					if stage != 1 || clean.Err() != nil {
						t.Fatal(stage, clean.Err())
					}
					stage = 2
					if mode == "cleanup error" {
						return errors.New("release failed")
					}
					return nil
				}}, nil
			})
			g := graderFunc(func(context.Context, eval.Case, eval.EpisodeResult) (eval.Grade, error) {
				stage = 1
				switch mode {
				case "grade error":
					return eval.Grade{}, errors.New("grading failed")
				case "cancel":
					cancel()
				}
				return eval.Grade{Passed: true, Score: 1}, nil
			})
			res := runTrial(ctx, Options{}, "r", eval.Case{}, eval.Variant{}, 1, d, g)
			if stage != 2 || mode != "cancel" && (res.Status != eval.TrialError || res.Grade != nil) {
				t.Fatal(res, stage)
			}
		})
	}
}
func TestComparisonsAndWriters(t *testing.T) {
	run := func(id string, status eval.TrialStatus) eval.RunResult {
		ts := []eval.TrialResult{{CaseID: "c", Trial: 1, Status: status}}
		m, _ := Aggregate(ts, 1)
		return eval.RunResult{ID: id, DatasetSHA256: strings.Repeat("a", 64), Suite: "<suite>", K: 1, Variants: []eval.VariantResult{{Variant: eval.Variant{Name: "a|b"}, Metrics: m, Trials: ts}}}
	}
	a, b := run("a", eval.TrialPassed), run("b", eval.TrialFailed)
	d := Compare(a, b).Deltas[0]
	if !d.Comparable || d.AvgTokens != nil {
		t.Fatal(d)
	}
	approx(t, d.PassHatK, -1)
	var out bytes.Buffer
	if err := CompareMarkdown(&out, a, b); err != nil || !strings.Contains(out.String(), `a\|b`) || !strings.Contains(out.String(), "-1.000") {
		t.Fatal(err, out.String())
	}
	out.Reset()
	if err := JSON(&out, a); err != nil || !json.Valid(out.Bytes()) {
		t.Fatal(err, out.String())
	}
	out.Reset()
	if err := Markdown(&out, a); err != nil || !strings.Contains(out.String(), "&lt;suite&gt;") {
		t.Fatal(err, out.String())
	}
	b.Variants[0].Trials[0].CaseID = "different"
	if d := Compare(a, b).Deltas[0]; d.Comparable || d.PassHatK != nil {
		t.Fatal(d)
	}
}
func TestDatasetFingerprint(t *testing.T) {
	a := eval.Case{ID: "a", Input: json.RawMessage(`{ "b":0,"a":9007199254740993 }`), Expected: json.RawMessage(`1`)}
	b := eval.Case{ID: "b", Input: json.RawMessage(`null`)}
	left, err := datasetHash([]eval.Case{a, b})
	if err != nil {
		t.Fatal(err)
	}
	a.Input = json.RawMessage(`{"a":9007199254740993,"b":0}`)
	right, err := datasetHash([]eval.Case{b, a})
	if err != nil || right != left {
		t.Fatal(err, left, right)
	}
	a.Input = json.RawMessage(`{"a":9007199254740992,"b":0}`)
	other, err := datasetHash([]eval.Case{a, b})
	if err != nil || other == left {
		t.Fatal(err, left, other)
	}
}

func TestComparisonRequiresMatchingLatencySamples(t *testing.T) {
	run := func(index int) eval.RunResult {
		ts := []eval.TrialResult{{CaseID: "voice", Trial: 1, Status: eval.TrialPassed}, {CaseID: "video", Trial: 1, Status: eval.TrialPassed}}
		ts[index].Episode.Metrics.TTFAMS = ptr(15.)
		m, err := Aggregate(ts, 1)
		if err != nil {
			t.Fatal(err)
		}
		return eval.RunResult{Suite: "same", K: 1, DatasetSHA256: strings.Repeat("0", 64), Variants: []eval.VariantResult{{Trials: ts, Metrics: m}}}
	}
	d := Compare(run(0), run(1)).Deltas[0]
	if !d.Comparable || d.TTFAP95MS != nil {
		t.Fatal(d)
	}
	approx(t, Compare(run(0), run(0)).Deltas[0].TTFAP95MS, 0)
}

func TestCostTracksActualModelForEachStep(t *testing.T) {
	obs := func(data string) eval.Observation {
		return eval.Observation{Type: eval.ModelStepEvent, Data: json.RawMessage(data)}
	}
	ep := eval.EpisodeResult{Metrics: eval.TrialMetrics{PromptTokens: ptr(int64(2_000_000)), CompletionTokens: ptr(int64(100_000)), LLMSteps: ptr(int64(2))},
		Trace: eval.Trajectory{obs(`{"model":"primary","input_tokens":500000,"output_tokens":100000}`), obs(`{"model":"compactor","input_tokens":1500000,"output_tokens":0}`)}}
	prices := map[string]Price{"primary": {InputUSDPerMillion: 10, OutputUSDPerMillion: 20}, "compactor": {InputUSDPerMillion: 1, OutputUSDPerMillion: 2}}
	approx(t, estimateCost(ep, "primary", prices), 8.5)
	delete(prices, "compactor")
	if estimateCost(ep, "primary", prices) != nil {
		t.Fatal("priced unpriced route as primary")
	}
	ep.Trace = ep.Trace[:1]
	if estimateCost(ep, "primary", prices) != nil {
		t.Fatal("priced only part of the run")
	}
}
