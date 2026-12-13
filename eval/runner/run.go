// Package runner schedules isolated benchmark episodes and aggregates their
// measured outcomes. Only the grader receives the expected result.
package runner

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/replay"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type Price struct {
	InputUSDPerMillion       float64  `json:"input_usd_per_million" yaml:"input_usd_per_million"`
	OutputUSDPerMillion      float64  `json:"output_usd_per_million" yaml:"output_usd_per_million"`
	CachedInputUSDPerMillion *float64 `json:"cached_input_usd_per_million,omitempty" yaml:"cached_input_usd_per_million,omitempty"`
}

type Options struct {
	eval.AgentTarget
	Mode, CassetteMode string
	InjectFaults       bool
	Suite              string
	DatasetDir         string
	K, Concurrency     int
	Variants           []eval.Variant
	Prices             map[string]Price
}

const MaxTrials = 100_000

func validNumber(x float64) bool { return x >= 0 && !math.IsInf(x, 0) && !math.IsNaN(x) }

func newID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:]), nil
}

func clonePtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneVariant(v eval.Variant) eval.Variant {
	v.DisabledMiddleware = slices.Clone(v.DisabledMiddleware)
	v.MaxRecentTurns = clonePtr(v.MaxRecentTurns)
	v.KeepFullToolTurns = clonePtr(v.KeepFullToolTurns)
	v.CodeModeEnabled = clonePtr(v.CodeModeEnabled)
	v.SyncCallContext = clonePtr(v.SyncCallContext)
	return v
}

func validVariant(v eval.Variant) bool {
	return api.ValidateDisabledMiddleware(v.DisabledMiddleware) == nil && strings.TrimSpace(v.Name) != "" && (v.MaxRecentTurns == nil || *v.MaxRecentTurns > 0) &&
		(v.KeepFullToolTurns == nil || *v.KeepFullToolTurns >= 0)
}

// Run returns a persistable report alongside the context error if execution
// is interrupted after the matrix starts. All admitted workers finish cleanup.
func Run(ctx context.Context, opts Options, loader eval.SuiteLoader, driver eval.EpisodeDriver, grader eval.EpisodeGrader) (eval.RunResult, error) {
	var r eval.RunResult
	if opts.K == 0 {
		opts.K = 1
	}
	if opts.Concurrency == 0 {
		opts.Concurrency = 1
	}
	if len(opts.Variants) == 0 {
		opts.Variants = []eval.Variant{{Name: "default"}}
	}
	if !opts.AgentTarget.Valid() || strings.TrimSpace(opts.Suite) == "" || loader == nil || driver == nil || grader == nil ||
		opts.K < 1 || opts.K > MaxTrials || opts.Concurrency < 1 || opts.Concurrency > 256 ||
		len(opts.Variants) > MaxTrials/opts.K {
		return r, errors.New("invalid suite, matrix dimensions, concurrency (1–256), or evaluation dependencies")
	}
	variantNames := map[string]bool{}
	for _, v := range opts.Variants {
		if !validVariant(v) || variantNames[v.Name] {
			return r, errors.New("invalid or duplicate matrix variant")
		}
		variantNames[v.Name] = true
	}
	for name, p := range opts.Prices {
		if name == "" || !validNumber(p.InputUSDPerMillion) || !validNumber(p.OutputUSDPerMillion) || (p.CachedInputUSDPerMillion != nil && !validNumber(*p.CachedInputUSDPerMillion)) {
			return r, errors.New("invalid evaluation model price")
		}
	}
	if (opts.Mode != "" && opts.Mode != "agent-api" && opts.Mode != "bff") ||
		(opts.CassetteMode != "" && opts.CassetteMode != "off" && opts.CassetteMode != "record" && opts.CassetteMode != "replay") {
		return r, errors.New("invalid evaluation transport or cassette mode")
	}
	cases, err := loader.Load(ctx, opts.DatasetDir)
	if err != nil {
		return r, fmt.Errorf("load suite: %w", err)
	}
	if len(cases) == 0 || len(cases) > MaxTrials/opts.K/len(opts.Variants) {
		return r, errors.New("empty suite or matrix exceeds 100000 trials")
	}
	caseIDs := map[string]bool{}
	for _, c := range cases {
		if strings.TrimSpace(c.ID) == "" || caseIDs[c.ID] || !json.Valid(c.Input) ||
			(len(c.Expected) > 0 && !json.Valid(c.Expected)) {
			return r, errors.New("invalid or duplicate suite case")
		}
		caseIDs[c.ID] = true
	}
	if err := ctx.Err(); err != nil {
		return r, err
	}
	id, err := newID()
	if err != nil {
		return r, err
	}
	digest, err := datasetHash(cases)
	if err != nil {
		return r, err
	}
	anchor := time.Now()
	r = eval.RunResult{AgentTarget: opts.AgentTarget, Mode: opts.Mode, CassetteMode: opts.CassetteMode, InjectFaults: opts.InjectFaults, ID: id, DatasetSHA256: digest, Source: "local_runner", Suite: opts.Suite, K: opts.K, StartedAt: anchor.UTC()}
	perVariant := len(cases) * opts.K
	for _, v := range opts.Variants {
		r.Variants = append(r.Variants, eval.VariantResult{Variant: cloneVariant(v), Trials: make([]eval.TrialResult, perVariant)})
	}
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range min(opts.Concurrency, perVariant*len(r.Variants)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				if ctx.Err() != nil {
					return
				}
				v := &r.Variants[i/perVariant]
				j := i % perVariant
				v.Trials[j] = runTrial(ctx, opts, r.ID, cases[j/opts.K], v.Variant, j%opts.K+1, driver, grader)
			}
		}()
	}
dispatch:
	for i := range perVariant * len(r.Variants) {
		select {
		case jobs <- i:
		case <-ctx.Done():
			break dispatch
		}
	}
	close(jobs)
	wg.Wait()
	interrupted := ctx.Err()
	if interrupted != nil {
		r.IncompleteReason = eval.RunInterrupted
		for i := range r.Variants {
			for j := range r.Variants[i].Trials {
				slot := &r.Variants[i].Trials[j]
				if slot.Status != "" {
					continue
				}
				c := cases[j/opts.K]
				// No worker entered this trial, so it incurred no model charges.
				*slot = eval.TrialResult{CaseID: c.ID, Category: c.Category, Trial: j%opts.K + 1, Status: eval.TrialError,
					Error: "not dispatched: " + interrupted.Error(), Episode: eval.EpisodeResult{Metrics: eval.TrialMetrics{CostUSD: new(float64)}}}
			}
		}
	}
	if err := RecomputeMetrics(&r); err != nil {
		return eval.RunResult{}, err
	}
	// UTC serialization strips Go's monotonic clock. Measure the interval
	// using the original anchor so wall-clock corrections cannot invert it.
	r.FinishedAt = r.StartedAt.Add(time.Since(anchor))
	return r, interrupted
}

// DatasetHash returns the canonical fingerprint used in trial receipts.
func DatasetHash(cases []eval.Case) (string, error) { return datasetHash(cases) }

// Loaders keep fixture references relative to their dataset root. Hash the
// portable records in case-ID order. Decode with UseNumber to preserve large
// integer oracle values during canonical object-key ordering.
func datasetHash(cases []eval.Case) (string, error) {
	records := slices.Clone(cases)
	slices.SortFunc(records, func(a, b eval.Case) int { return strings.Compare(a.ID, b.ID) })
	h := sha256.New()
	enc := json.NewEncoder(h)
	for _, record := range records {
		raw, err := json.Marshal(record)
		if err != nil {
			return "", err
		}
		var object map[string]any
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		if err = dec.Decode(&object); err != nil {
			return "", err
		}
		if err = enc.Encode(object); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

func runTrial(ctx context.Context, opts Options, runID string, c eval.Case, variant eval.Variant, ordinal int, driver eval.EpisodeDriver, grader eval.EpisodeGrader) (t eval.TrialResult) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	t = eval.TrialResult{CaseID: c.ID, Category: c.Category, Trial: ordinal, Status: eval.TrialError}
	target := opts.AgentTarget
	ctx, span := telemetry.Start(ctx, "lamp.eval.trial", telemetry.Run(runID), telemetry.Agent(target.AgentID), telemetry.Version(target.AgentVersion),
		attribute.Int("lamp.eval.trial", ordinal))
	if span.IsRecording() {
		// Trial numbers repeat across cases and variants. Dataset labels may
		// contain free text, so use stable identifiers for matrix comparisons.
		span.SetAttributes(
			attribute.String("lamp.eval.case_sha256", fmt.Sprintf("%x", sha256.Sum256([]byte(c.ID)))),
			attribute.String("lamp.eval.variant_sha256", fmt.Sprintf("%x", sha256.Sum256([]byte(variant.Name)))))
	}
	// Cleanup can invalidate a successfully graded trial. Publish the score
	// only after cleanup and never attach expected answers or judge text.
	defer func() {
		if !span.IsRecording() {
			return
		}
		span.SetAttributes(attribute.String("lamp.eval.status", string(t.Status)))
		if t.Grade == nil {
			telemetry.End(span, errors.New("evaluation incomplete"))
			return
		}
		span.SetAttributes(attribute.Float64("lamp.eval.score", t.Grade.Score), attribute.Bool("lamp.eval.passed", t.Grade.Passed))
		span.AddEvent("gen_ai.evaluation.result", trace.WithAttributes(
			attribute.String("gen_ai.evaluation.name", "episode"),
			attribute.Float64("gen_ai.evaluation.score.value", t.Grade.Score)))
		telemetry.End(span, nil)
	}()
	req := eval.EpisodeRequest{AgentTarget: target, RunID: runID, CaseID: c.ID, Category: c.Category, Input: slices.Clone(c.Input), Variant: cloneVariant(variant), Trial: ordinal, Mode: opts.Mode, CassetteMode: opts.CassetteMode, InjectFaults: opts.InjectFaults}
	ctx = replay.WithTrial(ctx, req)
	start := time.Now()
	episode, err := driver.RunEpisode(ctx, req)
	// Separate private evidence before any validation or result assignment.
	// Even an interrupted trial or a failed cleanup can return a report.
	answers := episode.IntermediateAnswers
	episode.IntermediateAnswers = nil
	privateTurns := len(answers) > 0
	episode.Mode = opts.Mode
	if err == nil && target.AgentID != "" && episode.AgentTarget != target {
		err = fmt.Errorf("episode did not execute the pinned agent %s@%d", target.AgentID, target.AgentVersion)
	}
	if err != nil && privateTurns {
		// A failed conversation can only supply a pre-final answer.
		episode.Output = nil
	}
	if cleanup := episode.Cleanup; cleanup != nil {
		episode.Cleanup = nil
		defer func() {
			cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cancel()
			if err := cleanup(cleanCtx); err != nil {
				t.Status = eval.TrialError
				t.Grade = nil
				t.Error = strings.TrimSpace(t.Error + " cleanup: " + trialErrorText(err, privateTurns))
			}
		}()
	}
	elapsed := float64(time.Since(start)) / float64(time.Millisecond)
	if elapsed <= 0 {
		elapsed = 0.001
	}
	if episode.Metrics.ElapsedMS == nil {
		episode.Metrics.ElapsedMS = &elapsed
	}
	t.Episode = episode
	defer func() {
		t.Episode.PresentationFrames = nil
		t.Episode.PresentationText = ""
		t.Episode.Canvas = nil
		t.Episode.MediaMetadata = nil
		t.Episode.Viewer = nil
	}()
	if !validTelemetry(episode.Metrics) || (len(episode.Output) > 0 && !json.Valid(episode.Output)) {
		// Keep the stored result serializable even when a driver returned NaN
		// or malformed JSON. The failed trial remains independently visible.
		t.Episode = eval.EpisodeResult{Metrics: eval.TrialMetrics{ElapsedMS: &elapsed}}
		t.Error = "driver returned invalid output or metrics"
		return t
	}
	for _, o := range episode.Trace {
		if o.Type == "" || (len(o.Data) > 0 && !json.Valid(o.Data)) {
			t.Episode.Trace = nil
			t.Error = "driver returned invalid observation"
			return t
		}
	}
	model := episode.Model
	if model == "" {
		model = variant.Model
	}
	if replay.FromContext(ctx).Replaying() {
		t.Episode.Metrics.CostUSD = new(float64)
	} else if t.Episode.Metrics.CostUSD == nil {
		t.Episode.Metrics.CostUSD = estimateCost(episode, model, opts.Prices)
	}
	if err != nil {
		t.Error = "driver: " + trialErrorText(err, privateTurns)
		return t
	}
	c.Input = slices.Clone(c.Input)
	c.Expected = slices.Clone(c.Expected)
	forGrade := t.Episode
	forGrade.IntermediateAnswers = answers
	g, err := grader.GradeEpisode(ctx, c, forGrade)
	if err != nil {
		t.Error = "grader: " + trialErrorText(err, privateTurns)
		return t
	}
	if !validNumber(g.Score) || g.Score > 1 {
		t.Error = "grader returned invalid score"
		return t
	}
	for _, v := range g.Criteria {
		if !validNumber(v) || v > 1 {
			t.Error = "grader returned invalid criterion score"
			return t
		}
	}
	t.Grade = &g
	t.Status = eval.TrialFailed
	if g.Passed {
		t.Status = eval.TrialPassed
	}
	return t
}

// A driver, grader or cleanup error may quote a private answer. Keep the
// stage and standard cancellation signal without storing arbitrary text.
func trialErrorText(err error, private bool) string {
	if !private {
		return err.Error()
	}
	for _, kind := range []error{context.Canceled, context.DeadlineExceeded, api.ErrInvalid} {
		if errors.Is(err, kind) {
			return kind.Error()
		}
	}
	return "turn evaluation failed"
}
