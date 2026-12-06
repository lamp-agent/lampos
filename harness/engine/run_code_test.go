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
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

var errSimulatedCodeCrash = errors.New("lost database reply")

type crashCodeStore struct {
	store.RunStore
	crashAt int
	before  bool
}

func (*crashCodeStore) ClaimRun(context.Context, string, time.Duration) (*store.Run, error) {
	return nil, nil
}

func (db *crashCodeStore) CompleteInnerCall(ctx context.Context, r store.Run, c store.InnerCall, raw json.RawMessage, failed bool) error {
	stop := db.crashAt == c.Index
	if stop && db.before {
		db.crashAt = 0
		return errSimulatedCodeCrash
	}
	err := db.RunStore.CompleteInnerCall(ctx, r, c, raw, failed)
	if err == nil && stop {
		db.crashAt = 0
		return errSimulatedCodeCrash
	}
	return err
}

type budgetCodeRegistry struct{ codeSequenceRegistry }

func (c *budgetCodeRegistry) Invoke(ctx context.Context, owner api.Scope, call providers.ToolCall) (json.RawMessage, error) {
	if _, err := c.codeSequenceRegistry.Invoke(ctx, owner, call); err != nil {
		return nil, err
	}
	return json.Marshal(strings.Repeat("x", 8100))
}

func TestCodeReplayRemembersAnOversizedAggregateResultAsACompletedError(t *testing.T) {
	ctx := context.Background()
	db := store.NewMemory()
	queue := &crashCodeStore{RunStore: db, crashAt: 9}
	reg := &budgetCodeRegistry{codeSequenceRegistry{classes: map[string]api.SideEffectClass{"lookup": api.ExternalMutation}}}
	calls := []providers.ToolCall{codeCall("script", "for(let n=1;n<=10;n++){tools.lookup({n})}; return true")}
	first, session := newCodeTestHarness(t, db, queue, reg, nil, calls)
	if _, err := first.SubmitRun(ctx, session.Owner, session.ID, "budget", TurnInput{Text: "collect"}); err != nil {
		t.Fatal(err)
	}
	r, err := untilCodeStops(t, first, claimStepTest(t, db, "first"))
	if !errors.Is(err, errCheckpointIO) || len(reg.executed) != 9 {
		t.Fatal(err, reg.executed)
	}
	if err := db.ReleaseRunLease(ctx, r); err != nil {
		t.Fatal(err)
	}
	second, _ := newCodeTestHarness(t, db, queue, reg, nil, calls)
	r, err = untilCodeStops(t, second, claimStepTest(t, db, "second"))
	if err != nil || r.Status != store.RunCompleted || len(reg.executed) != 9 {
		t.Fatalf("status=%s err=%v executions=%v", r.Status, err, reg.executed)
	}
	w, err := db.Recall(ctx, session.Owner, session.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range w.Events {
		if e.Role == api.Tool {
			var m providers.Message
			if json.Unmarshal(e.Tool, &m) != nil || len(m.Parts) != 1 || !strings.Contains(m.Parts[0].Text, codemode.ErrTool.Error()) {
				t.Fatal("expected a definitive code tool error")
			}
			return
		}
	}
	t.Fatal("missing outer tool receipt")
}

type codeSequenceRegistry struct {
	classes  map[string]api.SideEffectClass
	executed []int
	keys     []string
}

func (c *codeSequenceRegistry) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	defs := []providers.ToolDefinition{}
	for name := range c.classes {
		defs = append(defs, providers.ToolDefinition{Name: name, Parameters: json.RawMessage(`{"type":"object"}`)})
	}
	return defs, nil
}
func (c *codeSequenceRegistry) SideEffect(_ context.Context, _ api.Scope, name string) (api.SideEffectClass, error) {
	return c.classes[name], nil
}
func (c *codeSequenceRegistry) Invoke(ctx context.Context, _ api.Scope, call providers.ToolCall) (json.RawMessage, error) {
	var in struct{ N int }
	if err := json.Unmarshal([]byte(call.Arguments), &in); err != nil {
		return nil, err
	}
	key := api.ToolIdempotencyKeyFromContext(ctx)
	if len(key) != 64 || key != call.ID {
		return nil, errors.New("missing nested operation identity")
	}
	c.keys = append(c.keys, key)
	c.executed = append(c.executed, in.N)
	return json.Marshal(map[string]int{"n": in.N})
}

func codeCall(id, script string) providers.ToolCall {
	body, _ := json.Marshal(map[string]string{"script": script})
	return call(id, "run_tool_script", string(body))
}

func newCodeTestHarness(t *testing.T, db Store, queue store.RunStore, reg harness.ToolRegistry, remote RemoteJobTools, calls []providers.ToolCall) (*DynamicHarness, harness.Session) {
	t.Helper()
	owner := api.Scope{TenantID: "code", UserID: "owner"}
	_, session, err := db.EnsureDot(context.Background(), owner)
	if err != nil {
		t.Fatal(err)
	}
	vm, err := codemode.New(codemode.Limits{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	p := DefaultPrimaryProfile()
	p.CodeModeEnabled = true
	p.ComputerAccess = true
	p.ToolNames = []string{"run_tool_script"}
	defs, err := reg.List(context.Background(), owner)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range defs {
		p.ToolNames = append(p.ToolNames, d.Name)
	}
	model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		if req.Messages[len(req.Messages)-1].Role == api.User {
			return batch(emit, calls...)
		}
		return finish(emit)
	}}
	h, err := NewProfileFixture(Config{Store: db, Durable: queue, Tools: reg, CodeMode: vm, Primary: p, RemoteTools: remote,
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	return h, session
}

func untilCodeStops(t *testing.T, h *DynamicHarness, r store.Run) (store.Run, error) {
	t.Helper()
	var err error
	for i := 0; i < 20 && r.Status == store.RunRunning; i++ {
		r, err = h.ExecuteRunStep(context.Background(), r)
		if err != nil {
			return r, err
		}
	}
	if r.Status == store.RunRunning {
		t.Fatal("script did not reach a wait or terminal state")
	}
	return r, nil
}

const fiveCalls = `const rows=[]; for(let n=1;n<=5;n++){rows.push(tools.lookup({n,coin: Math.random(), at:Date.now()}).n)}; return rows`

func TestCodeReplayRestoresReceiptsAcrossReplicaAndOuterCalls(t *testing.T) {
	ctx := context.Background()
	db := store.NewMemory()
	queue := &crashCodeStore{RunStore: db, crashAt: 3}
	reg := &codeSequenceRegistry{classes: map[string]api.SideEffectClass{"lookup": api.ReadOnly}}
	calls := []providers.ToolCall{codeCall("script-a", fiveCalls), codeCall("script-b", `return tools.lookup({n:6})`)}
	a, s := newCodeTestHarness(t, db, queue, reg, nil, calls)
	if _, err := a.SubmitRun(ctx, s.Owner, s.ID, "script", TurnInput{Text: "collect"}); err != nil {
		t.Fatal(err)
	}
	r, err := untilCodeStops(t, a, claimStepTest(t, db, "first"))
	if !errors.Is(err, errCheckpointIO) || !slices.Equal(reg.executed, []int{1, 2, 3}) {
		t.Fatal(err, reg.executed)
	}
	old := r
	if err := db.ReleaseRunLease(ctx, r); err != nil {
		t.Fatal(err)
	}
	b, _ := newCodeTestHarness(t, db, queue, reg, nil, calls)
	r = claimStepTest(t, db, "second")
	if err := db.CheckInnerCallCount(ctx, old, 1, "script-a", 3); !errors.Is(err, store.ErrStaleLeaseFence) {
		t.Fatal("superseded VM read a receipt", err)
	}
	r, err = untilCodeStops(t, b, r)
	if err != nil || r.Status != store.RunCompleted || !slices.Equal(reg.executed, []int{1, 2, 3, 4, 5, 6}) {
		t.Fatal(err, r.Status, reg.executed)
	}
	unique := map[string]bool{}
	for _, key := range reg.keys {
		if unique[key] {
			t.Fatal("two calls shared a key")
		}
		unique[key] = true
	}
	window, err := db.Recall(ctx, s.Owner, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	var bodies []json.RawMessage
	for _, e := range window.Events {
		if e.Role == api.Tool {
			var payload providers.Message
			if err := json.Unmarshal(e.Tool, &payload); err != nil {
				t.Fatal(err)
			}
			var result codemode.Result
			if err := json.Unmarshal([]byte(payload.Parts[0].Text), &result); err != nil {
				t.Fatal(err)
			}
			bodies = append(bodies, result.Value)
		}
	}
	if len(bodies) != 2 || string(bodies[0]) != "[1,2,3,4,5]" || string(bodies[1]) != `{"n":6}` {
		t.Fatalf("script replies %s", bodies)
	}
}

func TestCodeUnconfirmedMutationParksAndApprovesOnlyOneInnerRetry(t *testing.T) {
	ctx := context.Background()
	db := store.NewMemory()
	queue := &crashCodeStore{RunStore: db, crashAt: 3, before: true}
	reg := &codeSequenceRegistry{classes: map[string]api.SideEffectClass{"lookup": api.ExternalMutation}}
	calls := []providers.ToolCall{codeCall("script", fiveCalls)}
	a, s := newCodeTestHarness(t, db, queue, reg, nil, calls)
	if _, err := a.SubmitRun(ctx, s.Owner, s.ID, "mutation", TurnInput{Text: "run"}); err != nil {
		t.Fatal(err)
	}
	r, err := untilCodeStops(t, a, claimStepTest(t, db, "first"))
	if !errors.Is(err, errCheckpointIO) {
		t.Fatal(err)
	}
	if err := db.ReleaseRunLease(ctx, r); err != nil {
		t.Fatal(err)
	}
	b, _ := newCodeTestHarness(t, db, queue, reg, nil, calls)
	for attempt := 1; attempt <= 2; attempt++ {
		r, err = untilCodeStops(t, b, claimStepTest(t, db, fmt.Sprint(attempt)))
		if err != nil || r.Status != store.RunWaitingApproval {
			t.Fatal(err, r.Status)
		}
		want := []int{1, 2, 3}
		if attempt == 2 {
			want = append(want, 3)
		}
		if !slices.Equal(reg.executed, want) {
			t.Fatal(reg.executed)
		}
		approval := r.Interaction
		if approval == nil || approval.ToolName != "lookup" {
			t.Fatal(approval, r.LastError)
		}
		accepted, err := db.DecideInteraction(ctx, s.Owner, r.ID, interactiveDecision(r, store.Approve))
		if err != nil {
			t.Fatal(err)
		}
		if duplicate, err := db.DecideInteraction(ctx, s.Owner, r.ID, interactiveDecision(r, store.Approve)); err != nil || duplicate.CheckpointStep != accepted.CheckpointStep {
			t.Fatal("confirmation retry rearmed a second time", err)
		}
		if attempt == 1 {
			queue.crashAt = 3
			r, err = untilCodeStops(t, b, claimStepTest(t, db, "approved"))
			if !errors.Is(err, errCheckpointIO) {
				t.Fatal(err, r.Status)
			}
			if err := db.ReleaseRunLease(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
	}
	r, err = untilCodeStops(t, b, claimStepTest(t, db, "confirmed-again"))
	if err != nil || r.Status != store.RunCompleted || !slices.Equal(reg.executed, []int{1, 2, 3, 3, 3, 4, 5}) {
		t.Fatal(err, r.Status, reg.executed)
	}
}

func TestCodeReplayChecksCurrentGrantAndClassificationBeforeUsingReceipts(t *testing.T) {
	for _, change := range []string{"remove grant", "reclassify"} {
		t.Run(change, func(t *testing.T) {
			ctx := context.Background()
			db := store.NewMemory()
			queue := &crashCodeStore{RunStore: db, crashAt: 3}
			reg := &codeSequenceRegistry{classes: map[string]api.SideEffectClass{"lookup": api.ReadOnly}}
			calls := []providers.ToolCall{codeCall("script", fiveCalls)}
			a, s := newCodeTestHarness(t, db, queue, reg, nil, calls)
			if _, err := a.SubmitRun(ctx, s.Owner, s.ID, "original", TurnInput{Text: "collect"}); err != nil {
				t.Fatal(err)
			}
			r, err := untilCodeStops(t, a, claimStepTest(t, db, "original"))
			if !errors.Is(err, errCheckpointIO) {
				t.Fatal(err)
			}
			if err := db.ReleaseRunLease(ctx, r); err != nil {
				t.Fatal(err)
			}
			if change == "remove grant" {
				delete(reg.classes, "lookup")
			} else {
				reg.classes["lookup"] = api.ExternalMutation
			}
			b, _ := newCodeTestHarness(t, db, queue, reg, nil, calls)
			r, err = untilCodeStops(t, b, claimStepTest(t, db, "resume"))
			if err != nil || r.Status != store.RunFailed || !slices.Equal(reg.executed, []int{1, 2, 3}) {
				t.Fatalf("status=%s err=%v executions=%v", r.Status, err, reg.executed)
			}
			w, err := db.Recall(ctx, s.Owner, s.ID)
			if err != nil {
				t.Fatal(err)
			}
			for _, event := range w.Events {
				if event.Role == api.Tool {
					t.Fatal("script exposed a receipt after journal or grant mismatch")
				}
			}
		})
	}
}
