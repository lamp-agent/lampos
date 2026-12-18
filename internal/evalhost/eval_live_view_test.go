package evalhost

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/providers"
)

func TestNativeLiveViewReadsCommittedEventsBeforeInferenceFinishes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	allowed := make(chan struct{})
	modelStarted := make(chan struct{})
	model := evalModelScript{stream: func(ctx context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		close(modelStarted)
		select {
		case <-allowed:
			return evalSay(emit, "Observed.")
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	driver, err := NewNativeEvalDriver(NativeEvalOptions{Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
	if err != nil {
		t.Fatal(err)
	}
	opened := make(chan eval.LiveView, 1)
	result := make(chan error, 1)
	go func() {
		_, err := driver.RunEpisode(ctx, eval.EpisodeRequest{
			OpenView: func(v eval.LiveView) { opened <- v },
			RunID:    "matrix", CaseID: "live-plan", Variant: eval.Variant{Name: "default"}, Trial: 1,
			Input: json.RawMessage(`{"scenario":"plan_tail","prompt":"Review the release."}`),
		})
		result <- err
	}()
	var view eval.LiveView
	select {
	case view = <-opened:
	case err := <-result:
		t.Fatalf("admission returned before opening the view: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if view.SessionID == "" || view.RunID == "" || view.Viewer.TenantID == "" || view.Viewer.UserID == "" {
		t.Fatal("stream lacks its authorized run scope")
	}
	select {
	case <-modelStarted:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case f, ok := <-view.Frames:
		if !ok || f.Type == "" {
			t.Fatal("no committed event while model is running")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(allowed)
	var completed bool
	for frame := range view.Frames {
		if frame.Type == "agent.run.completed" {
			completed = true
		}
	}
	if err := <-result; err != nil || !completed {
		t.Fatalf("missing final commit, completed=%t, err=%v", completed, err)
	}
}
