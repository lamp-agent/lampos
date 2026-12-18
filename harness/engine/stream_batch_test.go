package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestRealtimeBatchDefersActionsUntilGuidanceIsUsed(t *testing.T) {
	up := &testStream{events: make(chan providers.RealtimeEvent, 4)}
	rp := &realtimeFixture{stream: up}
	f := &fixtures{}
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"load_skills", "inspect"}
	p.SkillNames = []string{"calendar"}
	compactions := 0
	h, s := setup(t, Config{
		Primary: p, Tools: f, Skills: skillFixture{f},
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		},
		Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
			return rp, nil
		},
		Compact: func(context.Context, harness.Session, HarnessProfile) error {
			compactions++
			return nil
		},
	})
	up.events <- providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: "user", TurnID: "a", Text: "do this"}
	b := providers.RealtimeEvent{Kind: providers.ToolBatchReady, ToolCalls: []providers.ToolCall{
		call("first", "inspect", "{}"), call("guide", "load_skills", "{}"),
	}}
	up.events <- b
	up.events <- b
	c := call("retry", "inspect", "{}")
	up.events <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &c}
	close(up.events)
	err := (StreamDriver{h}).Run(context.Background(), CallRequest{CallID: uuid(), SessionID: s.ID, Owner: s.Owner, Mode: providers.Voice, SyncCallContext: true}, &testStream{})
	if err != nil {
		t.Fatal(err)
	}
	if compactions != 1 || f.ops.Load() != 1 || f.loads.Load() != 1 || len(up.sent) != 5 {
		t.Fatal(compactions, f.ops.Load(), f.loads.Load(), up.sent)
	}
	for i, id := range []string{"first", "guide", "first", "guide", "retry"} {
		r := up.sent[i].ToolResult
		if r == nil || r.CallID != id || r.IsError {
			t.Fatal(up.sent[i])
		}
		if id == "first" && string(r.Output) != deferredForGuidance {
			t.Fatal(r)
		}
	}
}

type streamBatchStore interface {
	Store
	store.RunStore
}

type streamBatchRuns struct {
	streamBatchStore
	onBatch func([]store.RunEvent) error
}

func (r *streamBatchRuns) AppendRunEvents(ctx context.Context, claim store.Run, events []store.RunEvent) error {
	if err := r.onBatch(events); err != nil {
		return err
	}
	return r.streamBatchStore.AppendRunEvents(ctx, claim, events)
}

func executeStreamingStep(t *testing.T, runs *streamBatchRuns, model scriptModel) (store.Run, error) {
	t.Helper()
	_, session, err := runs.EnsureDot(t.Context(), api.Scope{TenantID: "stream", UserID: "owner"})
	if err != nil {
		t.Fatal(err)
	}
	h, err := NewProfileFixture(Config{Store: runs.streamBatchStore, Durable: &controlledRuns{RunStore: runs},
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	if _, err := h.SubmitRun(t.Context(), session.Owner, session.ID, "stream", TurnInput{Text: "question"}); err != nil {
		t.Fatal(err)
	}
	r, err := h.ExecuteRunStep(t.Context(), claimStepTest(t, runs, "A"))
	if err != nil || r.Status != store.RunRunning {
		t.Fatalf("initial checkpoint: %s, %v", r.Status, err)
	}
	return h.ExecuteRunStep(t.Context(), r)
}

func TestStreamDeltaBatcherDurableOrder(t *testing.T) {
	checkStreamDeltaOrder(t, store.NewMemory())
}

func TestPostgresStreamDeltaBatcherDurableOrder(t *testing.T) {
	writer, reader := codePostgresPools(t)
	r, appends := checkStreamDeltaOrder(t, store.NewPostgres(writer))
	var transactions int
	if err := reader.QueryRowContext(t.Context(), `SELECT count(DISTINCT xmin::text) FROM run_stream_events
		WHERE session_id=$1 AND run_id=$2 AND event_type='text.delta'`, r.SessionID, r.ID).Scan(&transactions); err != nil {
		t.Fatal(err)
	}
	if transactions != appends {
		t.Fatalf("100 deltas in %d transactions, want %d", transactions, appends)
	}
	t.Logf("100 deltas committed in %d PostgreSQL transactions", transactions)
}

func checkStreamDeltaOrder(t *testing.T, db streamBatchStore) (store.Run, int) {
	t.Helper()
	var sizes []int
	runs := &streamBatchRuns{streamBatchStore: db, onBatch: func(events []store.RunEvent) error {
		if isStreamDelta(events[0].Type) {
			sizes = append(sizes, len(events))
		}
		return nil
	}}
	var want strings.Builder
	model := scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		for i := range 100 {
			text := fmt.Sprintf("%03d", i)
			want.WriteString(text)
			if err := emit(providers.ChatDelta{Text: text}); err != nil {
				return err
			}
			if i == 0 && !slices.Equal(sizes, []int{1}) {
				t.Fatal("first delta was buffered")
			}
		}
		return nil // no usage frame to force a final flush
	}}
	r, err := executeStreamingStep(t, runs, model)
	if err != nil || r.Status != store.RunCompleted {
		t.Fatalf("stream: %s, %v", r.Status, err)
	}
	if len(sizes) == 0 || len(sizes) > 10 || slices.Max(sizes) > 32 {
		t.Fatalf("unexpected delta batch sizes %v", sizes)
	}
	t.Logf("100 deltas in %d journal appends %v", len(sizes), sizes)
	events, err := runs.ListRunEvents(t.Context(), r.Owner, r.SessionID, 0, store.MaxPageSize)
	if err != nil {
		t.Fatal(err)
	}
	var got strings.Builder
	var count int
	for _, event := range events {
		switch event.Type {
		case "text.delta":
			var delta RuntimeEvent
			if err := json.Unmarshal(event.Data, &delta); err != nil {
				t.Fatal(err)
			}
			got.WriteString(delta.Text)
			count++
		case "turn.completed":
			if count != 100 {
				t.Fatalf("checkpoint after only %d deltas", count)
			}
		}
	}
	if count != 100 || got.String() != want.String() {
		t.Fatalf("journal contained %d deltas in order %q", count, got.String())
	}
	return r, len(sizes)
}

func TestStreamDeltaBatcherControlAndByteLimits(t *testing.T) {
	var batches []string
	runs := &streamBatchRuns{streamBatchStore: store.NewMemory(), onBatch: func(events []store.RunEvent) error {
		var kinds []string
		for _, event := range events {
			kinds = append(kinds, event.Type)
		}
		batches = append(batches, strings.Join(kinds, "+"))
		return nil
	}}
	model := scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		for _, d := range []providers.ChatDelta{
			{PublicSummary: "first"},
			{Text: strings.Repeat("a", 2048)},
			{PublicSummary: strings.Repeat("b", 2048)},
			{Text: "before usage"},
			{Usage: &providers.Usage{InputTokens: 1, OutputTokens: 1}},
			{Text: "partial"},
		} {
			if err := emit(d); err != nil {
				return err
			}
		}
		return api.ErrUnavailable
	}}
	r, err := executeStreamingStep(t, runs, model)
	if err != nil || r.Status != store.RunFailed {
		t.Fatalf("provider failure: %s, %v", r.Status, err)
	}
	want := []string{"model.started", "assistant.thinking.delta", "text.delta+assistant.thinking.delta", "text.delta", "model.usage", "text.delta"}
	if !slices.Equal(batches, want) {
		t.Fatalf("journal batches %v, want %v", batches, want)
	}
}

func TestStreamDeltaBatcherTimerFailureStopsProvider(t *testing.T) {
	writes := 0
	runs := &streamBatchRuns{streamBatchStore: store.NewMemory(), onBatch: func(events []store.RunEvent) error {
		if events[0].Type == "text.delta" {
			writes++
			if writes == 2 {
				return store.ErrStaleLeaseFence
			}
		}
		return nil
	}}
	model := scriptModel{next: func(ctx context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		for _, text := range []string{"first", "pending"} {
			if err := emit(providers.ChatDelta{Text: text}); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(3 * time.Second):
			t.Fatal("the timer failed to interrupt an idle provider")
			return nil
		}
	}}
	r, err := executeStreamingStep(t, runs, model)
	if !errors.Is(err, errCheckpointIO) || !errors.Is(err, store.ErrStaleLeaseFence) || r.CheckpointStep != 1 || writes != 2 {
		t.Fatalf("checkpoint %d after %d writes, err %v", r.CheckpointStep, writes, err)
	}
}
