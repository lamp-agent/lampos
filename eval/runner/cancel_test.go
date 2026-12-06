package runner

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/storage"
)

func TestInterruptedMatrixKeepsFinishedAndInFlightReceipts(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cases := loader{
		{ID: "first", Category: "text", Input: json.RawMessage("{}")},
		{ID: "interrupted", Category: "text", Input: json.RawMessage("{}")},
		{ID: "queued", Category: "text", Input: json.RawMessage("{}")},
	}
	var calls, cleaned int
	d := driverFunc(func(c context.Context, q eval.EpisodeRequest) (eval.EpisodeResult, error) {
		calls++
		ep := eval.EpisodeResult{
			Metrics: eval.TrialMetrics{CostUSD: ptr(float64(calls))}, Model: "fixture",
			MediaMetadata: json.RawMessage("{}"), PresentationText: "scoped", Canvas: &canvas.Document{},
			Viewer: &api.SessionViewer{}, PresentationFrames: []eval.PresentationFrame{{Type: "agent.run.started"}},
			Cleanup: func(clean context.Context) error { cleaned++; return clean.Err() },
		}
		if q.CaseID == "interrupted" {
			cancel()
			return ep, c.Err()
		}
		return ep, nil
	})
	g := graderFunc(func(c context.Context, q eval.Case, ep eval.EpisodeResult) (eval.Grade, error) {
		if ep.Mode != "bff" || ep.PresentationText != "scoped" || ep.Canvas == nil {
			return eval.Grade{}, errors.New("grader lost view evidence")
		}
		return eval.Grade{Passed: true, Score: 1}, nil
	})
	r, err := Run(ctx, Options{Suite: "billing", Mode: "bff", Concurrency: 1, Variants: []eval.Variant{{Name: "first"}, {Name: "later"}}}, cases, d, g)
	if !errors.Is(err, context.Canceled) || r.IncompleteReason != eval.RunInterrupted || calls != 2 || cleaned != 2 {
		t.Fatalf("calls=%d cleaned=%d err=%v", calls, cleaned, err)
	}
	if err = storage.ValidateRun(r); err != nil {
		t.Fatal(err)
	}
	v := r.Variants[0]
	if v.Metrics.Errors != 2 || v.Metrics.Passed != 1 || v.Metrics.ScoredCases != 1 || v.Trials[0].Status != eval.TrialPassed || v.Trials[1].Status != eval.TrialError || !strings.Contains(v.Trials[1].Error, "driver: context canceled") {
		t.Fatal(v)
	}
	approx(t, v.Metrics.TotalCostUSD, 3)
	approx(t, v.Trials[1].Episode.Metrics.CostUSD, 2)
	for i, variant := range r.Variants {
		for j, tr := range variant.Trials {
			if tr.CaseID != cases[j].ID || tr.Category != "text" || tr.Trial != 1 {
				t.Fatal(tr)
			}
			ep := tr.Episode
			if ep.PresentationText != "" || len(ep.PresentationFrames) != 0 || ep.Viewer != nil || ep.MediaMetadata != nil || ep.Canvas != nil {
				t.Fatal("private presentation material retained")
			}
			if i == 0 && j < 2 {
				continue
			}
			if tr.Status != eval.TrialError || tr.Grade != nil || !strings.HasPrefix(tr.Error, "not dispatched:") || ep.Metrics.ElapsedMS != nil || ep.Model != "" {
				t.Fatal(tr)
			}
			approx(t, ep.Metrics.CostUSD, 0)
		}
	}
}
