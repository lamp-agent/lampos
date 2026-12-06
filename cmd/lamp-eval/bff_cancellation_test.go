package main

import (
	"context"
	"encoding/json"
	"errors"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/eval"
)

type viewCandidate func(context.Context, eval.EpisodeRequest) (eval.EpisodeResult, error)

func (driver viewCandidate) RunEpisode(ctx context.Context, q eval.EpisodeRequest) (eval.EpisodeResult, error) {
	return driver(ctx, q)
}

func TestBFFViewLifecycle(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "lamp-app")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	build := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "./cmd/lamp-app")
	build.Dir = filepath.Join("..", "..")
	if data, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build consumer BFF: %v\n%s", err, data)
	}
	t.Setenv("LAMP_EVAL_APP_BIN", bin)
	req := eval.EpisodeRequest{CaseID: "fixture"}
	t.Run("canceled admission retains expense and cleanup", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var admitted, cleaned atomic.Int32
		cost := 0.37
		driver := viewTrialDriver{viewCandidate(func(work context.Context, _ eval.EpisodeRequest) (eval.EpisodeResult, error) {
			admitted.Add(1)
			cancel()
			<-work.Done()
			return eval.EpisodeResult{
				Metrics: eval.TrialMetrics{CostUSD: &cost},
				Cleanup: func(context.Context) error { cleaned.Add(1); return nil },
			}, work.Err()
		})}
		got, err := driver.RunEpisode(ctx, req)
		if !errors.Is(err, context.Canceled) || got.Cleanup == nil || got.Metrics.CostUSD == nil || *got.Metrics.CostUSD != cost || got.Metrics.BFFFirstSkeletonMS != nil || admitted.Load() != 1 || cleaned.Load() != 0 {
			t.Fatalf("lost candidate work on cancellation: %v, metrics %+v, admissions %d, cleanups %d", err, got.Metrics, admitted.Load(), cleaned.Load())
		}
		if err := got.Cleanup(t.Context()); err != nil || cleaned.Load() != 1 {
			t.Fatal("cleanup not transferred", err)
		}
	})
	t.Run("post-completion skeleton timing stays separate", func(t *testing.T) {
		badTiming := 123.0
		driver := viewTrialDriver{viewCandidate(func(context.Context, eval.EpisodeRequest) (eval.EpisodeResult, error) {
			return eval.EpisodeResult{SessionID: "session", RunID: "run", Canvas: &canvas.Document{ID: "doc", SessionID: "session", Title: "Notes", Kind: "markdown", CurrentRevision: 1},
				PresentationText: "Review <lamp-canvas id='doc' revision='1'/>", Metrics: eval.TrialMetrics{BFFFirstSkeletonMS: &badTiming}}, nil
		})}
		got, err := driver.RunEpisode(t.Context(), req)
		if err != nil || got.Metrics.BFFFirstSkeletonMS != nil {
			t.Fatalf("unexpected live timing %v or error %v", got.Metrics.BFFFirstSkeletonMS, err)
		}
		var evidence struct {
			Matched   bool     `json:"matched_canvas"`
			Delivery  string   `json:"upstream_delivery"`
			LocalTime *float64 `json:"post_completion_subscription_to_skeleton_ms"`
		}
		if len(got.Trace) != 1 || json.Unmarshal(got.Trace[0].Data, &evidence) != nil || evidence.Delivery != "fragmented_final_text" || !evidence.Matched || evidence.LocalTime == nil || *evidence.LocalTime <= 0 {
			t.Fatalf("missing post-completion hydration evidence: %+v", got.Trace)
		}
	})
	t.Run("visible presentation tags fail ordinary text case", func(t *testing.T) {
		driver := viewTrialDriver{viewCandidate(func(context.Context, eval.EpisodeRequest) (eval.EpisodeResult, error) {
			return eval.EpisodeResult{PresentationText: "visible <LAMP-TEST/>"}, nil
		})}
		out, err := driver.RunEpisode(t.Context(), req)
		if err == nil || !strings.Contains(err.Error(), "raw presentation tag") || len(out.Trace) != 1 {
			t.Fatalf("expected evidence for leaked tag in a text case: %v %+v", err, out.Trace)
		}
	})
}

func TestBFFLiveJournalReconnectionAndLimit(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	frames := make(chan eval.PresentationFrame, 2)
	j := &viewJournal{LiveView: eval.LiveView{Frames: frames}, changed: make(chan struct{}), stopped: make(chan struct{})}
	go j.collect(ctx, cancel)
	frames <- eval.PresentationFrame{Type: "agent.run.started"}
	frames <- eval.PresentationFrame{Type: "agent.message.delta"}
	for _, pos := range []int{0, 1, 0, 1} {
		got, ok := j.next(ctx, pos)
		if !ok || got.Type != []string{"agent.run.started", "agent.message.delta"}[pos] {
			t.Fatalf("reconnect at %d got %v, %t", pos, got, ok)
		}
	}
	frames <- eval.PresentationFrame{Type: "agent.message.delta", Data: make(json.RawMessage, maxViewJournalBytes)}
	<-j.stopped
	if cause := context.Cause(ctx); cause == nil || !strings.Contains(cause.Error(), "journal exceeded") {
		t.Fatalf("unbounded live stream did not cancel trial: %v", cause)
	}
	if _, ok := j.next(ctx, 2); ok {
		t.Fatal("published frame over memory bound")
	}
}
