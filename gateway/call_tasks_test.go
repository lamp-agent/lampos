package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

type callTaskWire struct {
	in  chan providers.RealtimeEvent
	out chan providers.RealtimeEvent
}

func newCallTaskWire() *callTaskWire {
	return &callTaskWire{make(chan providers.RealtimeEvent, 32), make(chan providers.RealtimeEvent, 32)}
}

func (p *callTaskWire) Open(context.Context, providers.RealtimeOptions) (providers.RealtimeSession, error) {
	return p, nil
}

func (p *callTaskWire) Close() error { return nil }

func (p *callTaskWire) Receive(ctx context.Context) (providers.RealtimeEvent, error) {
	select {
	case event := <-p.in:
		return event, nil
	case <-ctx.Done():
		return providers.RealtimeEvent{}, ctx.Err()
	}
}

func (p *callTaskWire) Send(ctx context.Context, event providers.RealtimeEvent) error {
	select {
	case p.out <- event:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func waitCallEvent(t *testing.T, ctx context.Context, wire *callTaskWire, kind providers.MediaKind) providers.RealtimeEvent {
	t.Helper()
	for {
		select {
		case e := <-wire.out:
			if e.Kind == kind {
				return e
			}
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", kind, ctx.Err())
		}
	}
}

type callTaskWorker struct {
	providers.Loopback
	passport chan string
	release  chan struct{}
}

func (w *callTaskWorker) Stream(ctx context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	raw, _, err := identity.PassportFromContext(ctx)
	if err != nil {
		return err
	}
	select {
	case w.passport <- raw:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-w.release:
		return emit(providers.ChatDelta{Text: "The report is ready.", FinishReason: "stop"})
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestPrivateCallDispatchesOverSignedRPCAndAnnouncesOnlyWhenIdle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	f := newIdentityFixture(t)
	worker := &callTaskWorker{passport: make(chan string, 1), release: make(chan struct{})}
	cfg := f.hooks
	cfg.Store, cfg.Durable = f.repo, f.repo
	cfg.Worker = engine.DefaultWorkerProfile()
	cfg.Worker.ToolNames = []string{"get_task_status"}
	cfg.Worker.ComputerAccess = true
	cfg.Chat = func(context.Context, providers.Role) (providers.ChatProvider, error) { return worker, nil }
	var err error
	f.service.kernel, err = engine.NewProfileFixture(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer f.service.kernel.Close()
	mux := http.NewServeMux()
	f.service.mountBrain(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	brain, err := newBrainClient(server.URL, "", f.keys[identity.Realtime])
	if err != nil {
		t.Fatal(err)
	}
	defer brain.HTTP().CloseIdleConnections()

	model, client := newCallTaskWire(), newCallTaskWire()
	p := f.hooks.Primary
	p.ToolNames = []string{"spawn_subagent", "get_task_status", "search_memory"}
	phone, err := engine.NewProfileFixture(engine.Config{Store: f.repo, Primary: p, Worker: cfg.Worker, Memory: f.repo,
		SpawnRemote: brain.spawn, CallTaskLookup: brain.callTaskStatus, Chat: cfg.Chat,
		Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) { return model, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer phone.Close()
	callCtx, endCall := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- (engine.StreamDriver{Harness: phone}).Run(callCtx, engine.CallRequest{Owner: f.root.Owner,
			SessionID: f.root.ID, CallID: newUUID(), Mode: providers.Voice, SyncCallContext: false}, client)
	}()
	defer func() { endCall(); <-done }()

	model.in <- providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: api.User, TurnID: "private", Text: "private spoken detail"}
	dispatchedAt := time.Now()
	model.in <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &providers.ToolCall{ID: "delegate", Name: "spawn_subagent",
		Arguments: `{"task":"prepare report","overrides":{"tool_names":["get_task_status"],"computer_access":false}}`}}
	accepted := waitCallEvent(t, ctx, model, providers.ToolResultSubmit)
	t.Logf("local signed dispatch acknowledged in %s", time.Since(dispatchedAt))
	var result struct {
		SessionID string `json:"session_id"`
	}
	if accepted.ToolResult == nil || accepted.ToolResult.IsError || json.Unmarshal(accepted.ToolResult.Output, &result) != nil || result.SessionID == "" {
		t.Fatalf("dispatch acknowledgement: %+v", accepted.ToolResult)
	}
	// The model can receive its acknowledgement and ask another question
	// while the independent worker is blocked on its real leased passport.
	var token string
	select {
	case token = <-worker.passport:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	claims, err := f.keys[identity.Computerd].VerifyPassport(token, f.root.Owner, result.SessionID, "tool:get_task_status")
	if err != nil || claims.Act == nil || claims.Act.SpawnDepth != 1 || claims.Act.ParentSessionID != f.root.ID ||
		claims.Act.Act == nil || claims.Act.Act.SessionID != f.root.ID || claims.Act.Act.RunID != "" ||
		!slices.Equal(claims.Scopes, []string{"tool:get_task_status"}) {
		t.Fatalf("worker did not receive the narrowed call grant: %v", err)
	}
	args, _ := json.Marshal(result)
	model.in <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &providers.ToolCall{ID: "status", Name: "get_task_status", Arguments: string(args)}}
	status := waitCallEvent(t, ctx, model, providers.ToolResultSubmit)
	if status.ToolResult == nil || status.ToolResult.IsError || !strings.Contains(string(status.ToolResult.Output), string(store.RunRunning)) {
		t.Fatal(status.ToolResult)
	}
	model.in <- providers.RealtimeEvent{Kind: providers.SpeechStart, TurnID: "next"}
	waitCallEvent(t, ctx, client, providers.SpeechStart)
	close(worker.release)
	notice := waitCallEvent(t, ctx, client, providers.TaskStatus)
	if notice.TaskSessionID != result.SessionID || notice.TaskStatus != string(store.RunCompleted) || notice.Text != "The report is ready." {
		t.Fatalf("wrong task completion: %+v", notice)
	}
	select {
	case event := <-model.out:
		if event.Kind == providers.Announce {
			t.Fatal("announced during speech")
		}
	default:
	}
	model.in <- providers.RealtimeEvent{Kind: providers.SpeechEnd, TurnID: "next"}
	model.in <- providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: api.Assistant, TurnID: "reply", Text: "Okay."}
	announcement := waitCallEvent(t, ctx, model, providers.Announce)
	if !strings.Contains(announcement.Text, notice.Text) || !strings.Contains(announcement.Text, `source="subagent_summary"`) ||
		!strings.Contains(announcement.VerbatimSpeech, notice.Text) || strings.Contains(announcement.VerbatimSpeech, "lamp_untrusted_data_") {
		t.Fatal(announcement.Text)
	}

	_, other, err := f.repo.EnsureDot(ctx, api.Scope{TenantID: "other", UserID: f.root.Owner.UserID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := brain.callTaskStatus(ctx, other, result.SessionID); !errors.Is(err, api.ErrForbidden) && !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("foreign task status: %v", err)
	}
	events, err := f.repo.History(ctx, f.root.Owner, f.root.ID, 0, 10)
	if err != nil || len(events) != 1 || events[0].Role != api.System ||
		strings.Contains(events[0].Text, "private spoken detail") || strings.Contains(events[0].Text, "report") {
		t.Fatalf("private call history %+v, %v", events, err)
	}
	child, err := f.repo.Get(ctx, f.root.Owner, result.SessionID)
	if err != nil || child.Kind != harness.Task || child.SpawnedFromEventID != events[0].ID {
		t.Fatal("private call lost its metadata-only source", err)
	}
}
