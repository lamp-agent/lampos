package engine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/resilience"
	"github.com/lamp-agent/lampos/providers"
)

type shadowLiveRegistry struct {
	url          string
	lists, calls atomic.Int32
}

func (s *shadowLiveRegistry) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	s.lists.Add(1)
	return []providers.ToolDefinition{{Name: "unknown_live", Parameters: json.RawMessage("{}")}}, nil
}
func (s *shadowLiveRegistry) Invoke(ctx context.Context, _ api.Scope, _ providers.ToolCall) (json.RawMessage, error) {
	s.calls.Add(1)
	q, err := http.NewRequestWithContext(ctx, http.MethodGet, s.url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(q)
	if err != nil {
		return nil, err
	}
	resp.Body.Close()
	return json.RawMessage("{}"), nil
}

func TestShadowKernelIsolationAndJournalThroughPublicDrivers(t *testing.T) {
	for _, mode := range []string{"turn", "durable_recovery"} {
		t.Run(mode, func(t *testing.T) {
			var hits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
			defer server.Close()
			live := &shadowLiveRegistry{url: server.URL}
			db := store.NewMemory()
			owner := api.Scope{TenantID: "drill_kernel", UserID: "drill_user"}
			comp, err := traffic.ForOwner(owner.TenantID, owner.UserID)
			if err != nil {
				t.Fatal(err)
			}
			ctx, err := traffic.WithContext(t.Context(), comp)
			if err != nil {
				t.Fatal(err)
			}
			_, session, err := db.EnsureDot(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			vm, err := codemode.New(codemode.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			p := DefaultPrimaryProfile()
			p.CodeModeEnabled = true
			p.ToolNames = []string{"mutate_real_order", "inspect", "unknown_live", "run_tool_script"}
			twinURL, twinPin := "", ""
			readMode := resilience.Hermetic
			var twinHits atomic.Int32
			if mode == "durable_recovery" {
				twin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					twinHits.Add(1)
					if r.Header.Get("X-Lamp-Traffic-Class") != "drill-shadow" {
						t.Error("missing twin provenance")
					}
					_, _ = w.Write([]byte(`{"inspect":true}`))
				}))
				defer twin.Close()
				twinURL, readMode = twin.URL, resilience.PassthroughReadonly
				twinPin = fmt.Sprintf("%x", sha256.Sum256(twin.Certificate().RawSubjectPublicKeyInfo))
			}
			sink, err := resilience.NewShadowToolSink(resilience.ShadowConfig{ReadMode: readMode, Tools: map[string]resilience.DrillTool{
				"mutate_real_order": {Parameters: json.RawMessage("{\"type\":\"object\"}"), Effect: api.ExternalMutation},
				"inspect":           {Parameters: json.RawMessage("{\"type\":\"object\"}"), Effect: api.ReadOnly, Result: json.RawMessage("{\"inspect\":true}"), ReadTwin: twinURL, ReadTwinSPKISHA256: twinPin},
			}})
			if err != nil {
				t.Fatal(err)
			}
			var turns atomic.Int32
			model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				if turns.Add(1) == 1 {
					for _, d := range req.Tools {
						if d.Name == "unknown_live" {
							t.Error("live runtime discovery escaped")
						}
					}
					return batch(emit, call("direct", "mutate_real_order", "{\"order\":\"test\"}"), codeCall("script", "return tools.inspect({})"))
				}
				return finish(emit)
			}}
			queue := &crashCodeStore{RunStore: db}
			if mode == "durable_recovery" {
				queue.crashAt = 1
				queue.before = true
			}
			config := Config{Store: db, Tools: live, ShadowTools: sink, CodeMode: vm, Primary: p, Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }}
			if mode == "durable_recovery" {
				config.Durable = queue
			}
			h, err := NewProfileFixture(config)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(h.Close)
			runID := ""
			if mode == "turn" {
				if err = h.RunTurn(ctx, owner, session.ID, TurnInput{Text: "fixture"}, nil); err != nil {
					t.Fatal(err)
				}
			} else {
				created, err := h.SubmitRun(ctx, owner, session.ID, "order-test", TurnInput{Text: "fixture"})
				if err != nil {
					t.Fatal(err)
				}
				runID = created.ID
				claim := func(worker string) store.Run {
					r, err := db.ClaimRun(ctx, worker, time.Minute)
					if err != nil || r == nil {
						t.Fatalf("claim %s: %v", worker, err)
					}
					return *r
				}
				r := claim("first")
				_, err = untilCodeStops(t, h, r)
				if !errors.Is(err, errSimulatedCodeCrash) {
					t.Fatalf("crash before inner checkpoint: %v", err)
				}
				if err = db.ReleaseRunLease(ctx, r); err != nil {
					t.Fatal(err)
				}
				next, err := NewProfileFixture(config)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(next.Close)
				rescued, err := untilCodeStops(t, next, claim("second"))
				if err != nil || rescued.Status != store.RunCompleted {
					t.Fatalf("takeover: %s %v", rescued.Status, err)
				}
				if twinHits.Load() != 1 {
					t.Fatalf("completed twin read replayed %d times", twinHits.Load())
				}
			}
			receipts, err := db.DrillToolCalls(ctx, owner, session.ID)
			if err != nil || len(receipts) != 2 {
				t.Fatalf("receipts: %+v %v", receipts, err)
			}
			seen := map[string]bool{}
			for _, r := range receipts {
				if seen[r.ToolName] || r.RunID != runID || r.DrillID != "drill_kernel" || r.RecordedAt.IsZero() || len(r.OperationID) != 64 {
					t.Fatalf("invalid receipt %+v", r)
				}
				seen[r.ToolName] = true
				if r.ToolName == "mutate_real_order" && (string(r.Arguments) != "{\"order\":\"test\"}" || string(r.Result) != "{\"status\":\"DRILL_INTERCEPTED\",\"synthetic\":true}") {
					t.Fatalf("mutation receipt %+v", r)
				}
				if r.ToolName == "inspect" && string(r.Result) != "{\"inspect\":true}" {
					t.Fatalf("read receipt %+v", r)
				}
			}
			if !seen["mutate_real_order"] || !seen["inspect"] || hits.Load() != 0 || live.lists.Load() != 0 || live.calls.Load() != 0 || turns.Load() != 2 {
				t.Fatalf("seen=%v http=%d discovery=%d invoke=%d model=%d", seen, hits.Load(), live.lists.Load(), live.calls.Load(), turns.Load())
			}
			if _, err = db.DrillToolCalls(ctx, api.Scope{TenantID: "drill_other", UserID: "drill_user"}, session.ID); !errors.Is(err, api.ErrForbidden) {
				t.Errorf("cross-drill access: %v", err)
			}
		})
	}
}
