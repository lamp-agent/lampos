package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type scriptModel struct {
	providers.Loopback
	next func(context.Context, providers.ChatRequest, func(providers.ChatDelta) error) error
}

func (m scriptModel) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	return m.next(ctx, r, emit)
}

type fixtures struct {
	loads  atomic.Int32
	ops    atomic.Int32
	invoke func(context.Context, providers.ToolCall) (json.RawMessage, error)
}

func (f *fixtures) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	return []providers.ToolDefinition{{Name: "inspect", Description: "Return fixture", Parameters: json.RawMessage(`{"type":"object"}`)}}, nil
}

func (f *fixtures) Invoke(ctx context.Context, _ api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	f.ops.Add(1)
	if f.invoke != nil {
		return f.invoke(ctx, c)
	}
	return json.RawMessage(`{"ok":true}`), nil
}

type skillFixture struct {
	f *fixtures
}

func (s skillFixture) Definitions([]string) []providers.ToolDefinition {
	return []providers.ToolDefinition{{Name: "load_skills", Parameters: json.RawMessage(`{"type":"object"}`)}}
}

func (s skillFixture) Invoke(context.Context, api.Scope, []string, providers.ToolCall) (json.RawMessage, error) {
	s.f.loads.Add(1)
	return json.RawMessage(`{"guidance":"read your calendar first"}`), nil
}

func setup(t *testing.T, cfg Config) (*DynamicHarness, harness.Session) {
	t.Helper()
	repo := store.NewMemory()
	_, s, err := repo.EnsureDot(context.Background(), api.Scope{TenantID: "one", UserID: "two"})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Store = repo
	h, err := NewProfileFixture(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	return h, s
}

func call(id, name, args string) providers.ToolCall {
	return providers.ToolCall{ID: id, Name: name, Arguments: args}
}

func batch(emit func(providers.ChatDelta) error, calls ...providers.ToolCall) error {
	return emit(providers.ChatDelta{FinishReason: "tool_calls", ToolCalls: calls})
}

func finish(emit func(providers.ChatDelta) error) error {
	return emit(providers.ChatDelta{Text: "done", FinishReason: "stop"})
}

func TestTurnSkillBarrier(t *testing.T) {
	f := &fixtures{}
	step := 0
	model := scriptModel{next: func(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		step++
		switch step {
		case 1:
			return batch(emit, call("c1", "inspect", "{}"), call("c2", "load_skills", "{}"), call("c3", "load_skills", "{}"))
		case 2:
			if f.ops.Load() != 0 || f.loads.Load() != 2 {
				t.Fatal("operational call escaped guidance barrier")
			}
			tail := r.Messages[len(r.Messages)-3:]
			for i, m := range tail {
				if m.ToolCallID != fmt.Sprintf("c%d", i+1) {
					t.Fatal("out of order", tail)
				}
			}
			if tail[0].Parts[0].Text != deferredForGuidance {
				t.Fatal(tail[0])
			}
			return batch(emit, call("c4", "inspect", "{}"))
		default:
			return finish(emit)
		}
	}}
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"inspect", "load_skills"}
	p.SkillNames = []string{"calendar"}
	h, s := setup(t, Config{Primary: p, Tools: f, Skills: skillFixture{f}, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return model, nil
	}})
	err := h.RunTurn(context.Background(), s.Owner, s.ID, TurnInput{Text: "read calendar"}, nil)
	if err != nil || step != 3 || f.ops.Load() != 1 {
		t.Fatal(err, step, f.ops.Load())
	}
}

func TestBoundedParallelToolsPreserveOriginalOrder(t *testing.T) {
	p := DefaultPrimaryProfile()
	p.MaxToolConcurrency = 2
	p.ToolNames = []string{"inspect"}
	started := make(chan string, 3)
	release := map[string]chan struct{}{"a": make(chan struct{}), "b": make(chan struct{}), "c": make(chan struct{})}
	f := &fixtures{invoke: func(ctx context.Context, c providers.ToolCall) (json.RawMessage, error) {
		started <- c.ID
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release[c.ID]:
			return json.Marshal(c.ID)
		}
	}}
	model := providers.Loopback{}
	h, s := setup(t, Config{Primary: p, Tools: f, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return model, nil
	}})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	defs, err := h.definitions(ctx, s, p)
	if err != nil {
		t.Fatal(err)
	}
	calls := []providers.ToolCall{call("a", "inspect", "{}"), call("b", "inspect", "{}"), call("c", "inspect", "{}")}
	type report struct {
		out []json.RawMessage
		err error
	}
	done := make(chan report, 1)
	go func() {
		r, e := h.execute(ctx, s, harness.SessionEvent{}, p, defs, calls)
		done <- report{r, e}
	}()
	wait := func() string {
		t.Helper()
		select {
		case n := <-started:
			return n
		case <-ctx.Done():
			t.Fatal("tool execution was serialized")
			return ""
		}
	}
	x, y := wait(), wait()
	if x == "c" || y == "c" || x == y {
		t.Fatal(x, y)
	}
	select {
	case z := <-started:
		t.Fatal("concurrency limit exceeded", z)
	default:
	}
	close(release[y])
	if z := wait(); z != "c" {
		t.Fatal(z)
	}
	close(release["c"])
	close(release[x])
	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	for i, c := range calls {
		if string(r.out[i]) != fmt.Sprintf("%q", c.ID) {
			t.Fatal(r.out)
		}
	}
}

func TestCodeModeUsesThreeCallsInOneModelTool(t *testing.T) {
	f := &fixtures{}
	exec, err := codemode.New(codemode.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	p := DefaultPrimaryProfile()
	p.CodeModeEnabled = true
	p.ToolNames = []string{"inspect", "run_tool_script"}
	steps := 0
	model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		steps++
		if steps == 1 {
			return batch(emit, call("script", "run_tool_script", `{"script":"tools.inspect({}); tools.inspect({}); return tools.inspect({})"}`))
		}
		var result codemode.Result
		last := r.Messages[len(r.Messages)-1]
		if err := json.Unmarshal([]byte(last.Parts[0].Text), &result); err != nil || result.Calls != 3 {
			t.Fatalf("%s: %v", last.Parts[0].Text, err)
		}
		return finish(emit)
	}}
	h, s := setup(t, Config{Primary: p, Tools: f, CodeMode: exec, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return model, nil
	}})
	if err := h.RunTurn(context.Background(), s.Owner, s.ID, TurnInput{Text: "inspect"}, nil); err != nil || steps != 2 || f.ops.Load() != 3 {
		t.Fatal(err, steps, f.ops.Load())
	}
}

func TestRunOverridesOnlyNarrowGrants(t *testing.T) {
	p := DefaultWorkerProfile()
	p.ToolNames = []string{"inspect", "computer.open"}
	p.SkillNames = []string{"calendar"}
	p.CodeModeEnabled = true
	p.ComputerAccess = true
	off := false
	narrow, err := ResolveProfile(p, RunOverrides{ToolNames: []string{"inspect"}, SkillNames: []string{}, CodeModeEnabled: &off, ComputerAccess: &off})
	if err != nil || narrow.CodeModeEnabled || narrow.ComputerAccess || !slices.Equal(narrow.ToolNames, []string{"inspect"}) || len(narrow.SkillNames) != 0 {
		t.Fatal(narrow, err)
	}
	for _, bad := range []RunOverrides{{ToolNames: []string{"destroy"}}, {SkillNames: []string{"payroll"}}, {ModelRole: providers.Judge}, {Model: "other"}} {
		if _, err := ResolveProfile(p, bad); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("grant widened", bad, err)
		}
	}
}

func TestSpawnBindsOriginAndWorkerOverride(t *testing.T) {
	got := make(chan string, 1)
	var once sync.Once
	model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, e func(providers.ChatDelta) error) error {
		once.Do(func() {
			got <- r.Model
		})
		return finish(e)
	}}
	wp := DefaultWorkerProfile()
	wp.AllowedModels = []string{"worker-local"}
	h, s := setup(t, Config{Worker: wp, Chat: func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
		if role != providers.Worker {
			return nil, errors.New("unexpected worker role")
		}
		return model, nil
	}})
	ctx := context.Background()
	origin, err := h.append(ctx, &s, harness.SessionEvent{Modality: api.Text, Role: api.User, Text: "please delegate"})
	if err != nil {
		t.Fatal(err)
	}
	child, err := h.Spawn(ctx, s, origin, SpawnRequest{Task: "check", Mode: harness.Queued, Overrides: RunOverrides{Model: "worker-local"}})
	if err != nil || child.Kind != harness.Task || child.SpawnedFromEventID != origin.ID || child.ParentSessionID != s.ID || child.Owner != s.Owner {
		t.Fatal(child, err)
	}
	select {
	case m := <-got:
		if m != "worker-local" {
			t.Fatal(m)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not execute")
	}
}
