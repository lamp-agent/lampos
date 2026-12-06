package engine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type observedAdmission struct {
	SessionWriteAdmission
	attempts chan string
}

func (a *observedAdmission) WithSessionWrite(ctx context.Context, owner api.Scope, id string, fn func(context.Context) error) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case a.attempts <- id:
	}
	return a.SessionWriteAdmission.WithSessionWrite(ctx, owner, id, fn)
}

type audioProbe struct {
	*testStream
	audio chan struct{}
}

func (p *audioProbe) Send(ctx context.Context, e providers.RealtimeEvent) error {
	if e.Kind == providers.AudioChunk {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case p.audio <- struct{}{}:
		}
	}
	return p.testStream.Send(ctx, e)
}

func awaitAdmissionTest[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-ctx.Done():
		t.Fatal("timed out waiting for admission test event", ctx.Err())
		var zero T
		return zero
	}
}

func TestCallCommitWaitsForTurnToolResultWhileAudioFlows(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	gate := &observedAdmission{store.NewMemoryAdmission(), make(chan string, 4)}
	toolStart := make(chan struct{}, 1)
	release := make(chan struct{})
	tools := &fixtures{invoke: func(ctx context.Context, _ providers.ToolCall) (json.RawMessage, error) {
		toolStart <- struct{}{}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
			return json.RawMessage(`{"changed":true}`), nil
		}
	}}
	model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		if r.Messages[len(r.Messages)-1].Role == api.Tool {
			return finish(emit)
		}
		return batch(emit, call("effect", "inspect", "{}"))
	}}
	up := &audioProbe{&testStream{events: make(chan providers.RealtimeEvent, 1)}, make(chan struct{}, 1)}
	profile := DefaultPrimaryProfile()
	profile.ToolNames = []string{"inspect"}
	h, primary := setup(t, Config{
		Primary: profile, Tools: tools, Admission: gate,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
		Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
			return &realtimeFixture{stream: up}, nil
		},
	})
	textDone := make(chan error, 1)
	go func() {
		textDone <- h.RunTurn(ctx, primary.Owner, primary.ID, TurnInput{Text: "perform action"}, nil)
	}()
	awaitAdmissionTest(t, ctx, gate.attempts)
	awaitAdmissionTest(t, ctx, toolStart)

	client := &testStream{events: make(chan providers.RealtimeEvent, 1)}
	up.events <- providers.RealtimeEvent{Kind: providers.TranscriptFinal, Text: "speech", Role: api.User, TurnID: "turn"}
	close(up.events)
	callDone := make(chan error, 1)
	go func() {
		callDone <- (StreamDriver{h}).Run(ctx, CallRequest{
			CallID: uuid(), SessionID: primary.ID, Owner: primary.Owner, Mode: providers.Voice, SyncCallContext: true,
		}, client)
	}()
	awaitAdmissionTest(t, ctx, gate.attempts) // Transcript writer is now competing with the unfinished tool.
	client.events <- providers.RealtimeEvent{Kind: providers.AudioChunk, Data: []byte{0, 0}}
	awaitAdmissionTest(t, ctx, up.audio)
	close(release)
	if err := awaitAdmissionTest(t, ctx, textDone); err != nil {
		t.Fatal(err)
	}
	if err := awaitAdmissionTest(t, ctx, callDone); err != nil {
		t.Fatal(err)
	}
	w, err := h.cfg.Store.Recall(ctx, primary.Owner, primary.ID)
	if err != nil {
		t.Fatal(err)
	}
	if tools.ops.Load() != 1 || len(w.Events) != 5 {
		t.Fatalf("tool invocations=%d, committed events=%d", tools.ops.Load(), len(w.Events))
	}
	if w.Events[0].Role != api.User || w.Events[1].Role != api.Assistant || w.Events[2].Role != api.Tool ||
		w.Events[3].Text != "done" || w.Events[4].Modality != api.AudioCall || w.Events[4].Text != "speech" {
		t.Fatal("unexpected event order", w.Events)
	}
	var assistant, result providers.Message
	if err := json.Unmarshal(w.Events[1].Tool, &assistant); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(w.Events[2].Tool, &result); err != nil {
		t.Fatal(err)
	}
	if len(assistant.ToolCalls) != 1 || assistant.ToolCalls[0].ID != "effect" || result.ToolCallID != "effect" {
		t.Fatal("tool result does not match its request", assistant, result)
	}
}

func TestWaitingTurnCanCancelWhileAnotherSessionRuns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	gate := &observedAdmission{store.NewMemoryAdmission(), make(chan string, 4)}
	h, primary := setup(t, Config{Admission: gate, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	task, err := harness.Manual(harness.Dot{Owner: primary.Owner, ID: primary.DotID}, uuid(), harness.Task)
	if err != nil {
		t.Fatal(err)
	}
	if err = h.cfg.Store.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	err = gate.SessionWriteAdmission.WithSessionWrite(ctx, primary.Owner, primary.ID, func(owned context.Context) error {
		waiting, stop := context.WithCancel(owned)
		defer stop()
		done := make(chan error, 1)
		go func() {
			done <- h.RunTurn(waiting, primary.Owner, primary.ID, TurnInput{Text: "cancel me"}, nil)
		}()
		awaitAdmissionTest(t, ctx, gate.attempts)
		if err := h.RunTurn(ctx, task.Owner, task.ID, TurnInput{Text: "independent"}, nil); err != nil {
			return err
		}
		stop()
		return awaitAdmissionTest(t, ctx, done)
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	w, err := h.cfg.Store.Recall(ctx, primary.Owner, primary.ID)
	if err != nil || w.Head != 0 {
		t.Fatal("cancelled request wrote events", w.Head, err)
	}
	w, err = h.cfg.Store.Recall(ctx, task.Owner, task.ID)
	if err != nil || w.Head != 2 {
		t.Fatal("independent session did not finish", w.Head, err)
	}
}

type failedRelease struct{ err error }

func (f failedRelease) WithSessionWrite(ctx context.Context, _ api.Scope, _ string, fn func(context.Context) error) error {
	if err := fn(ctx); err != nil {
		return err
	}
	return f.err
}

func TestTurnWaitsForWriterConfirmationBeforePublishingSuccess(t *testing.T) {
	lost := errors.New("write ownership lost")
	h, s := setup(t, Config{Admission: failedRelease{lost}, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	completed := false
	err := h.RunTurn(context.Background(), s.Owner, s.ID, TurnInput{Text: "hello"}, func(e RuntimeEvent) error {
		completed = completed || e.Type == "turn.completed"
		return nil
	})
	if !errors.Is(err, lost) || completed {
		t.Fatalf("turn completed=%t after ownership loss, err=%v", completed, err)
	}
}
