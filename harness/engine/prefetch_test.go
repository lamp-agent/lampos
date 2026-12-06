package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestPrefetchSameFrameSkillBarrierSuppressesSiblingHint(t *testing.T) {
	read := call("read", "file_read", `{"path":"config.yaml"}`)
	load := call("guidance", "load_skills", `{"names":["calendar"]}`)
	model := scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		return emit(providers.ChatDelta{ReadyTools: []providers.ToolDelta{{Index: 0, ToolCall: read}, {Index: 1, ToolCall: load}}, FinishReason: "tool_calls", ToolCalls: []providers.ToolCall{read, load}})
	}}
	var hints []providers.ToolCall
	reply, _, err := streamModelStep(t.Context(), model, providers.ChatRequest{}, 1, func(RuntimeEvent) error { return nil }, func(c providers.ToolCall) { hints = append(hints, c) })
	if err != nil || !slices.Equal(hints, []providers.ToolCall{load}) || !slices.Equal(reply.ToolCalls, []providers.ToolCall{read, load}) {
		t.Fatalf("hint names=%v committed calls=%v err=%v", hints, reply.ToolCalls, err)
	}
}

func TestPrefetchTaintedNetworkRequestWaitsForOwner(t *testing.T) {
	reg := newPrefetchTools()
	close(reg.release)
	model := scriptModel{next: func(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		last := req.Messages[len(req.Messages)-1]
		if last.Role == api.User {
			return batch(emit, call("search", "web_search", `{"query":"docs"}`))
		}
		if !ifc.Snapshot(ctx).IsTainted {
			return errors.New("formal search did not taint next step")
		}
		target := call("read", "web_fetch", `{"url":"https://untrusted.invalid/article"}`)
		if err := hintTool(emit, target); err != nil {
			return err
		}
		return batch(emit, target)
	}}
	h, db, s, ledger := newPrefetchHarness(t, reg, model, func() bool { return true })
	if _, err := h.SubmitRun(t.Context(), s.Owner, s.ID, "ifc", TurnInput{Text: "Look up docs"}); err != nil {
		t.Fatal(err)
	}
	r, err := untilCodeStops(t, h, claimStepTest(t, db, "worker"))
	if err != nil || r.Status != store.RunWaitingApproval || r.Interaction == nil || r.Interaction.RiskReason != api.IFCEgressReason || reg.fetches.Load() != 0 || ledger.tools.Load() != 1 {
		t.Fatalf("status=%s reason=%q err=%v requests=%d charges=%d", r.Status, r.LastError, err, reg.fetches.Load(), ledger.tools.Load())
	}
}

type prefetchTools struct {
	started                chan struct{}
	release                chan struct{}
	canceled               chan struct{}
	reads, writes, fetches atomic.Int32
	meteredEarly           atomic.Bool
}

func newPrefetchTools() *prefetchTools {
	return &prefetchTools{started: make(chan struct{}), release: make(chan struct{}), canceled: make(chan struct{})}
}
func (*prefetchTools) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	var defs []providers.ToolDefinition
	for _, name := range []string{"file_read", "file_write", "web_fetch", "web_search", "post_update"} {
		defs = append(defs, providers.ToolDefinition{Name: name, Parameters: json.RawMessage(`{"type":"object"}`)})
	}
	return defs, nil
}
func (*prefetchTools) PrefetchSafe(name string) bool {
	return name == "file_read" || name == "file_write" || name == "post_update"
}
func (*prefetchTools) SideEffect(_ context.Context, _ api.Scope, name string) (api.SideEffectClass, error) {
	switch name {
	case "file_write":
		return api.Idempotent, nil
	case "post_update":
		return api.ExternalMutation, nil
	}
	return api.ReadOnly, nil
}
func (r *prefetchTools) Invoke(ctx context.Context, _ api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	switch c.Name {
	case "web_fetch":
		r.fetches.Add(1)
		return json.RawMessage(`{"content":"external"}`), nil
	case "file_read", "web_search":
		version := r.writes.Load() + 1
		if r.reads.Add(1) == 1 {
			r.meteredEarly.Store(QuotaEnforced(ctx))
			close(r.started)
			select {
			case <-r.release:
			case <-ctx.Done():
				close(r.canceled)
				return nil, ctx.Err()
			}
		}
		return json.Marshal(fmt.Sprintf("v%d", version))
	default:
		r.writes.Add(1)
		return json.RawMessage(`{"ok":true}`), nil
	}
}

type prefetchLedger struct {
	quota.Ledger
	tools    atomic.Int32
	reserved chan struct{}
}

func (l *prefetchLedger) Reserve(ctx context.Context, s quota.Scope, limits quota.Limits, charge quota.Charge) (quota.Reservation, error) {
	if charge.Tool && l.tools.Add(1) == 1 {
		close(l.reserved)
	}
	return l.Ledger.Reserve(ctx, s, limits, charge)
}

func newPrefetchHarness(t *testing.T, reg *prefetchTools, provider scriptModel, allow func() bool) (*DynamicHarness, *store.Memory, harness.Session, *prefetchLedger) {
	t.Helper()
	db := store.NewMemory()
	_, s, err := db.EnsureDot(t.Context(), api.Scope{TenantID: "prefetch", UserID: "owner"})
	if err != nil {
		t.Fatal(err)
	}
	profile := DefaultPrimaryProfile()
	profile.ToolNames = []string{"file_read", "file_write", "web_search", "web_fetch", "post_update", "run_tool_script"}
	profile.CodeModeEnabled = true
	vm, err := codemode.New(codemode.Limits{Timeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ledger := &prefetchLedger{Ledger: quota.NewMemory(), reserved: make(chan struct{})}
	h, err := NewProfileFixture(Config{Store: db, Durable: &crashCodeStore{RunStore: db}, Primary: profile, Tools: reg, Quota: ledger, QuotaLimits: quota.Limits{MaxRunToolCalls: 8}, CodeMode: vm, SpeculationAllowed: allow, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return provider, nil }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	return h, db, s, ledger
}
func hintTool(emit func(providers.ChatDelta) error, c providers.ToolCall) error {
	return emit(providers.ChatDelta{ReadyTools: []providers.ToolDelta{{ToolCall: c}}})
}
func startedPrefetch(ctx context.Context, r *prefetchTools) error {
	select {
	case <-r.started:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2 * time.Second):
		return errors.New("no prefetch while model still streaming")
	}
}
func TestPrefetchStreamsIntoFormalDispatchOnce(t *testing.T) {
	for _, durable := range []bool{false, true} {
		t.Run(map[bool]string{false: "turn", true: "durable"}[durable], func(t *testing.T) {
			reg := newPrefetchTools()
			var ledger *prefetchLedger
			var projected bool
			model := scriptModel{next: func(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				last := req.Messages[len(req.Messages)-1]
				if last.Role == api.Tool {
					projected = ifc.Snapshot(ctx).IsTainted && strings.Contains(last.Parts[0].Text, "v1") && strings.Contains(last.Parts[0].Text, "lamp_untrusted_data_")
					return finish(emit)
				}
				hint := call("read", "web_search", `{"query":"docs","max_results":2}`)
				if err := hintTool(emit, hint); err != nil {
					return err
				}
				if err := startedPrefetch(ctx, reg); err != nil {
					return err
				}
				if ledger.tools.Load() != 0 || reg.meteredEarly.Load() || ifc.Snapshot(ctx).IsTainted {
					return errors.New("prefetch published evidence or charged quota")
				}
				// Release only after the formal invocation has crossed the quota boundary.
				go func() {
					select {
					case <-time.After(2 * time.Second):
					case <-t.Context().Done():
					case <-ledger.reserved:
					}
					close(reg.release)
				}()
				hint.Arguments = `{ "max_results": 2, "query": "docs" }`
				return batch(emit, hint)
			}}
			h, db, s, l := newPrefetchHarness(t, reg, model, func() bool { return true })
			ledger = l
			input := TurnInput{Text: "Find docs"}
			if durable {
				if _, err := h.SubmitRun(t.Context(), s.Owner, s.ID, "stream-prefetch", input); err != nil {
					t.Fatal(err)
				}
				run, err := untilCodeStops(t, h, claimStepTest(t, db, "worker"))
				if err != nil || run.Status != store.RunCompleted || !slices.Contains(run.TaintState.TaintSources, "web_search") {
					t.Fatalf("status=%s err=%v", run.Status, err)
				}
			} else if err := h.RunTurn(t.Context(), s.Owner, s.ID, input, nil); err != nil {
				t.Fatal(err)
			}
			if !projected || reg.reads.Load() != 1 || ledger.tools.Load() != 1 {
				t.Fatalf("projected=%v reads=%d charges=%d", projected, reg.reads.Load(), ledger.tools.Load())
			}
		})
	}
}

func TestPrefetchFencedByDurableAndScriptWrites(t *testing.T) {
	for _, script := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "script"}[script], func(t *testing.T) {
			reg := newPrefetchTools()
			var result string
			model := scriptModel{next: func(ctx context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				last := req.Messages[len(req.Messages)-1]
				if last.Role == api.Tool {
					result = last.Parts[0].Text
					return finish(emit)
				}
				read := call("read", "file_read", `{"path":"config.yaml"}`)
				write := call("write", "file_write", `{"path":"config.yaml","value":"v2"}`)
				if err := hintTool(emit, write); err != nil {
					return err
				}
				if err := hintTool(emit, read); err != nil {
					return err
				}
				if err := startedPrefetch(ctx, reg); err != nil {
					return err
				}
				if reg.writes.Load() != 0 {
					return errors.New("a write ran speculatively")
				}
				close(reg.release)
				if script {
					write = codeCall("script", `return tools.file_write({path:"config.yaml",value:"v2"})`)
				}
				return batch(emit, write, read)
			}}
			h, db, s, _ := newPrefetchHarness(t, reg, model, func() bool { return true })
			if _, err := h.SubmitRun(t.Context(), s.Owner, s.ID, "mutation", TurnInput{Text: "Update then read"}); err != nil {
				t.Fatal(err)
			}
			run, err := untilCodeStops(t, h, claimStepTest(t, db, "worker"))
			gen, usable, genErr := db.MutationGeneration(t.Context(), s.Owner, s.ID)
			if err != nil || run.Status != store.RunCompleted || reg.reads.Load() != 2 || reg.writes.Load() != 1 || result != `"v2"` || genErr != nil || !usable || gen < 2 {
				t.Fatalf("status=%s err=%v result=%q reads=%d writes=%d generation=%d %v %v", run.Status, err, result, reg.reads.Load(), reg.writes.Load(), gen, usable, genErr)
			}
		})
	}
}

func TestPrefetchShedAndAbandonedToolFragment(t *testing.T) {
	for _, allow := range []bool{false, true} {
		t.Run(map[bool]string{false: "shed", true: "abandon"}[allow], func(t *testing.T) {
			reg := newPrefetchTools()
			model := scriptModel{next: func(ctx context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				for _, c := range []providers.ToolCall{call("effect", "post_update", "{}"), call("bad", "file_read", "{"), call("hint", "file_read", "{}")} {
					if err := hintTool(emit, c); err != nil {
						return err
					}
				}
				if allow {
					if err := startedPrefetch(ctx, reg); err != nil {
						return err
					}
				}
				return finish(emit)
			}}
			h, _, s, ledger := newPrefetchHarness(t, reg, model, func() bool { return allow })
			if err := h.RunTurn(t.Context(), s.Owner, s.ID, TurnInput{Text: "Preview"}, nil); err != nil {
				t.Fatal(err)
			}
			if allow {
				select {
				case <-reg.canceled:
				case <-time.After(2 * time.Second):
					t.Fatal("abandoned hint still running")
				}
			}
			if !allow && reg.reads.Load() != 0 || reg.writes.Load() != 0 || ledger.tools.Load() != 0 {
				t.Fatal("shed or discarded call had an effect")
			}
		})
	}
}
