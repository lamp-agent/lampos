package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/providers"
)

type boundaryRegistry struct {
	codeSequenceRegistry
	calls  []providers.ToolCall
	err    error
	panics bool
}

func boundaryTools() *boundaryRegistry {
	return &boundaryRegistry{codeSequenceRegistry: codeSequenceRegistry{classes: map[string]api.SideEffectClass{"lookup": api.ReadOnly}}}
}
func (r *boundaryRegistry) Invoke(_ context.Context, _ api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	r.calls = append(r.calls, c)
	if r.panics {
		panic("private diagnostic from tool")
	}
	return json.RawMessage(`{"ok":true}`), r.err
}

func requireRunFault(t *testing.T, db store.RunStore, session harness.Session, run store.Run, code string, category fault.Category) {
	t.Helper()
	log, err := db.ListRunEvents(context.Background(), session.Owner, session.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range log {
		if e.RunID != run.ID || e.Type != "turn.failed" {
			continue
		}
		var event RuntimeEvent
		if err := json.Unmarshal(e.Data, &event); err != nil {
			t.Fatal(err)
		}
		if event.Fault == nil || event.Fault.Category != category || len(event.Fault.TraceID) != 32 || event.Fault.Code != code || event.Code != code || strings.Contains(string(e.Data), "private diagnostic") {
			t.Fatalf("incorrect terminal envelope %s", e.Data)
		}
		return
	}
	t.Fatal("no durable turn.failed envelope")
}

func TestToolFaultRoutesAtDurableDispatch(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cat    fault.Category
		status store.RunStatus
		code   string
	}{
		{"cognitive", fault.CognitiveRecoverable, store.RunCompleted, ""},
		{"client", fault.ClientInvalid, store.RunCompleted, ""},
		{"policy", fault.PolicyViolation, store.RunCompleted, ""},
		{"transient", fault.TransientUpstream, store.RunWaitingTimer, ""},
		{"capacity", fault.CapacityExhausted, store.RunFailed, "quota_exceeded"},
		{"unknown", fault.InternalInvariant, store.RunFailed, "internal_error"},
		{"panic", fault.InternalInvariant, store.RunFailed, "internal_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db, reg := store.NewMemory(), boundaryTools()
			cause := errors.New("private diagnostic from tool")
			reg.err = fault.New(tc.cat, cause)
			if tc.name == "unknown" {
				reg.err = cause
			}
			reg.panics = tc.name == "panic"
			worker, session := newCodeTestHarness(t, db, &crashCodeStore{RunStore: db}, reg, nil, []providers.ToolCall{call("lookup-1", "lookup", `{}`)})
			if _, err := worker.SubmitRun(ctx, session.Owner, session.ID, "route", TurnInput{Text: "read"}); err != nil {
				t.Fatal(err)
			}
			run, err := untilCodeStops(t, worker, claimStepTest(t, db, "worker"))
			if err != nil || run.Status != tc.status || len(reg.calls) != 1 {
				t.Fatalf("status=%s err=%v dispatches=%d", run.Status, err, len(reg.calls))
			}
			if tc.code != "" {
				requireRunFault(t, db, session, run, tc.code, tc.cat)
				return
			}
			if run.Status == store.RunWaitingTimer {
				if run.WakeAt.IsZero() || run.LeaseOwner != "" {
					t.Fatal("retry retained the worker or has no deadline")
				}
				return
			}
			events, err := db.History(ctx, session.Owner, session.ID, 0, 100)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range events {
				if e.Role != api.Tool {
					continue
				}
				var m providers.Message
				if err := json.Unmarshal(e.Tool, &m); err != nil || len(m.Parts) != 1 {
					t.Fatalf("invalid stored receipt %v", err)
				}
				var receipt fault.Envelope
				if err := json.Unmarshal([]byte(m.Parts[0].Text), &receipt); err != nil || receipt.Category != tc.cat || len(receipt.TraceID) != 32 || strings.Contains(m.Parts[0].Text, "private diagnostic") {
					t.Fatalf("tool feedback %s, %v", m.Parts[0].Text, err)
				}
				return
			}
			t.Fatal("no tool feedback")
		})
	}
}

type toolFaultStore interface {
	Store
	store.RunStore
}

func TestToolFaultIdenticalFailuresSurviveTakeover(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		db := store.NewMemory()
		checkToolFailureTakeover(t, db, db)
	})
	t.Run("postgres", func(t *testing.T) {
		a, b := codePostgresPools(t)
		checkToolFailureTakeover(t, store.NewPostgres(a), store.NewPostgres(b))
	})
}

func checkToolFailureTakeover(t *testing.T, first, second toolFaultStore) {
	t.Helper()
	ctx := context.Background()
	reg := boundaryTools()
	rounds := 0
	model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		rounds++
		if rounds > 2 {
			return errors.New("unexpected third inference")
		}
		return batch(emit, call(fmt.Sprintf("lookup-%d", rounds), "lookup", "[]"))
	}}
	worker := func(db toolFaultStore) (*DynamicHarness, harness.Session) {
		h, s := newCodeTestHarness(t, db, &crashCodeStore{RunStore: db}, reg, nil, nil)
		h.cfg.Chat = func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }
		return h, s
	}
	a, s := worker(first)
	if _, err := a.SubmitRun(ctx, s.Owner, s.ID, "loop", TurnInput{Text: "read"}); err != nil {
		t.Fatal(err)
	}
	r := claimStepTest(t, first, "first")
	for i := 0; i < 8; i++ {
		var err error
		r, err = a.ExecuteRunStep(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		var cp runCheckpoint
		if err := json.Unmarshal(r.Checkpoint, &cp); err != nil {
			t.Fatal(err)
		}
		if cp.ToolFailures.Count == 1 {
			break
		}
		if i == 7 {
			t.Fatal("first rejection was not checkpointed")
		}
	}
	if err := first.ReleaseRunLease(ctx, r); err != nil {
		t.Fatal(err)
	}
	b, _ := worker(second)
	r, err := untilCodeStops(t, b, claimStepTest(t, second, "second"))
	if err != nil || r.Status != store.RunFailed || r.LastError != "tool_retry_limit" || rounds != 2 || len(reg.calls) != 0 {
		t.Fatalf("status=%s last=%s err=%v rounds=%d calls=%d", r.Status, r.LastError, err, rounds, len(reg.calls))
	}
	requireRunFault(t, second, s, r, "tool_retry_limit", fault.CognitiveRecoverable)
}

func TestToolFaultCodeReplayCountsFailedInnerReceiptOnce(t *testing.T) {
	ctx := context.Background()
	db, reg := store.NewMemory(), boundaryTools()
	reg.err = fault.New(fault.CognitiveRecoverable, errors.New("private diagnostic"))
	queue := &crashCodeStore{RunStore: db, crashAt: 1}
	calls := []providers.ToolCall{codeCall("script-a", "return tools.lookup({x:1})"), codeCall("script-b", "return tools.lookup({x:1})")}
	a, s := newCodeTestHarness(t, db, queue, reg, nil, calls)
	if _, err := a.SubmitRun(ctx, s.Owner, s.ID, "code", TurnInput{Text: "read"}); err != nil {
		t.Fatal(err)
	}
	r, err := untilCodeStops(t, a, claimStepTest(t, db, "first"))
	if !errors.Is(err, errCheckpointIO) || len(reg.calls) != 1 {
		t.Fatalf("first pass: %v, dispatched=%d", err, len(reg.calls))
	}
	if err := db.ReleaseRunLease(ctx, r); err != nil {
		t.Fatal(err)
	}
	b, _ := newCodeTestHarness(t, db, queue, reg, nil, calls)
	r, err = untilCodeStops(t, b, claimStepTest(t, db, "second"))
	if err != nil || r.Status != store.RunFailed || r.LastError != "tool_retry_limit" || len(reg.calls) != 2 {
		t.Fatalf("status=%s last=%s err=%v calls=%d", r.Status, r.LastError, err, len(reg.calls))
	}
	requireRunFault(t, db, s, r, "tool_retry_limit", fault.CognitiveRecoverable)
}

func TestToolFaultModelBoundaryBeforeDispatch(t *testing.T) {
	ctx := context.Background()
	db, reg := store.NewMemory(), boundaryTools()
	queue := &crashCodeStore{RunStore: db}
	h, s := newCodeTestHarness(t, db, queue, reg, nil, []providers.ToolCall{call("fixed", "lookup", "```json\n{ \"z\": true, \"a\": 1, }\n```")})
	if _, err := h.SubmitRun(ctx, s.Owner, s.ID, "repair", TurnInput{Text: "read"}); err != nil {
		t.Fatal(err)
	}
	r, err := untilCodeStops(t, h, claimStepTest(t, db, "first"))
	if err != nil || r.Status != store.RunCompleted || len(reg.calls) != 1 || reg.calls[0].Arguments != `{"a":1,"z":true}` {
		t.Fatalf("status=%s err=%v calls=%v", r.Status, err, reg.calls)
	}

	h.cfg.Chat = func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return scriptModel{next: func(context.Context, providers.ChatRequest, func(providers.ChatDelta) error) error {
			return boundary.ErrDegenerateOutput
		}}, nil
	}
	if _, err := h.SubmitRun(ctx, s.Owner, s.ID, "degenerate", TurnInput{Text: "next"}); err != nil {
		t.Fatal(err)
	}
	r, err = untilCodeStops(t, h, claimStepTest(t, db, "second"))
	if err != nil || r.Status != store.RunFailed || r.LastError != "model_output_degenerate" || len(reg.calls) != 1 {
		t.Fatalf("status=%s last=%s err=%v calls=%v", r.Status, r.LastError, err, reg.calls)
	}
	requireRunFault(t, db, s, r, "model_output_degenerate", fault.CognitiveRecoverable)
}

func TestToolFaultRealtimeStreakFollowsConfirmedUserTurn(t *testing.T) {
	for _, syncHistory := range []bool{false, true} {
		for _, replay := range []bool{false, true} {
			t.Run(fmt.Sprintf("sync_%t/replay_%t", syncHistory, replay), func(t *testing.T) {
				up := &testStream{events: make(chan providers.RealtimeEvent, 16)}
				reg := boundaryTools()
				reg.err = fault.New(fault.CognitiveRecoverable, nil)
				profile := DefaultPrimaryProfile()
				profile.ToolNames = []string{"lookup"}
				h, s := setup(t, Config{Primary: profile, Tools: reg, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
					return providers.Loopback{}, nil
				}, Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
					return &realtimeFixture{stream: up}, nil
				}})
				userFinal := func(id string) {
					up.events <- providers.RealtimeEvent{Kind: providers.TranscriptFinal, Role: api.User, TurnID: id, Text: "Read order"}
				}
				tool := func(id string) {
					c := call(id, "lookup", "{}")
					up.events <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &c}
				}
				up.events <- providers.RealtimeEvent{Kind: providers.SpeechStart, TurnID: "u-1"}
				userFinal("u-1")
				tool("call-1")
				up.events <- providers.RealtimeEvent{Kind: providers.SpeechStart, TurnID: "u-2"}
				if replay {
					userFinal("u-1")
				} else {
					userFinal("u-2")
				}
				tool("call-2")
				close(up.events)
				err := (StreamDriver{h}).Run(t.Context(), CallRequest{Owner: s.Owner, SessionID: s.ID, CallID: uuid(), Mode: providers.Voice, SyncCallContext: syncHistory}, &testStream{})
				if replay && !errors.Is(err, errToolRetryLimit) || !replay && err != nil || len(reg.calls) != 2 {
					t.Fatalf("sync=%v replay=%v err=%v dispatches=%d", syncHistory, replay, err, len(reg.calls))
				}
			})
		}
	}
}

type rejectedComputerJob struct {
	jobToolFixture
	status int
}

func (f *rejectedComputerJob) StartToolJob(context.Context, api.Scope, string, string, providers.ToolCall) (hands.JobReceipt, error) {
	f.starts++
	return hands.JobReceipt{}, hands.StatusError{Code: f.status}
}

func TestToolFaultRejectedComputerJobDoesNotRetry(t *testing.T) {
	for _, tc := range []struct {
		status   int
		category fault.Category
		code     string
	}{{429, fault.CapacityExhausted, "quota_exceeded"}, {500, fault.InternalInvariant, "internal_error"}} {
		t.Run(tc.code, func(t *testing.T) {
			ctx := context.Background()
			db := store.NewMemory()
			jobs := &rejectedComputerJob{status: tc.status}
			worker, s := newCodeTestHarness(t, db, &crashCodeStore{RunStore: db}, jobs, jobs, []providers.ToolCall{call("job", "computer_exec", "{}")})
			if _, err := worker.SubmitRun(ctx, s.Owner, s.ID, "computer-job", TurnInput{Text: "Run the command."}); err != nil {
				t.Fatal(err)
			}
			r, err := untilCodeStops(t, worker, claimStepTest(t, db, "first"))
			if err != nil || r.Status != store.RunFailed || jobs.starts != 1 || jobs.polls != 0 {
				t.Fatalf("status=%s err=%v starts=%d polls=%d", r.Status, err, jobs.starts, jobs.polls)
			}
			requireRunFault(t, db, s, r, tc.code, tc.category)
		})
	}
}

func TestToolFaultDirectFailureStopsNextScriptAtFirstRepeat(t *testing.T) {
	db, reg := store.NewMemory(), boundaryTools()
	reg.err = fault.New(fault.CognitiveRecoverable, nil)
	h, s := newCodeTestHarness(t, db, &crashCodeStore{RunStore: db}, reg, nil, nil)
	modelCalls := 0
	model := scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		modelCalls++
		if modelCalls == 1 {
			return batch(emit, call("read", "lookup", `{"x":1}`))
		}
		if modelCalls == 2 {
			return batch(emit, codeCall("js", "try { tools.lookup({x:1}) } catch(e) {}; return tools.lookup({x:2})"))
		}
		return errors.New("unexpected model retry")
	}}
	h.cfg.Chat = func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }
	err := (TurnDriver{h}).RunTurn(t.Context(), TurnRequest{Owner: s.Owner, SessionID: s.ID, Text: "read"})
	if !errors.Is(err, errToolRetryLimit) || fault.Classify(err).Envelope("").Code != "tool_retry_limit" || modelCalls != 2 || len(reg.calls) != 2 {
		t.Fatalf("err=%v model=%d tools=%d", err, modelCalls, len(reg.calls))
	}
}
