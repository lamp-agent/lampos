package engine

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestDurableRunUsageWithoutQuota(t *testing.T) {
	db := store.NewMemory()
	requests := 0
	model := scriptModel{next: func(ctx context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		if QuotaEnforced(ctx) {
			t.Fatal("usage recording enabled quota enforcement")
		}
		requests++
		price := &providers.TokenPricing{Input: 1_000_000, Cached: 500_000, Output: 2_000_000}
		for _, output := range []int64{1, 2, 2} {
			u := providers.Usage{InputTokens: 10, CachedPromptTokens: 4, OutputTokens: output}.WithPricing(price)
			if err := emit(providers.ChatDelta{Usage: &u}); err != nil {
				return err
			}
		}
		if requests == 1 {
			return batch(emit, call("call-id", "inspect", "{}"))
		}
		return finish(emit)
	}}
	h, _, s := durableReplicas(t, db, &controlledRuns{RunStore: db}, &fixtures{}, model)
	h.cfg.Durable = db
	h.cfg.QuotaLimits = quota.Limits{}
	h.cfg.Quota = nil
	compacted := false
	h.cfg.Compact = func(ctx context.Context, _ harness.Session, _ HarnessProfile) error {
		_, err := MeteredCompactor(&verifierQuotaModel{}).Complete(ctx, providers.ChatRequest{})
		if err != nil {
			t.Fatalf("post-commit summary used the released execution lease: %v", err)
		}
		compacted = true
		return nil
	}
	if _, err := h.SubmitRun(t.Context(), s.Owner, s.ID, "meter", TurnInput{Text: "inspect"}); err != nil {
		t.Fatal(err)
	}
	r, err := untilCodeStops(t, h, claimStepTest(t, db, "worker"))
	if err != nil || r.Status != store.RunCompleted {
		t.Fatal(r.Status, r.LastError, err)
	}
	got, err := db.GetRun(t.Context(), s.Owner, r.ID)
	want := api.RunUsage{InputTokens: 20, CachedTokens: 8, OutputTokens: 4, CostMicros: 24, ToolCalls: 1}
	if err != nil || requests != 2 || !compacted || got.SelfUsage != want || got.SubtreeUsage != want {
		t.Fatalf("requests=%d self=%+v subtree=%+v err=%v", requests, got.SelfUsage, got.SubtreeUsage, err)
	}
}

func TestRunUsageAcrossCodeReplayAndLeaseTakeover(t *testing.T) {
	db := store.NewMemory()
	queue := struct {
		*crashCodeStore
		store.RunUsageStore
	}{&crashCodeStore{RunStore: db, crashAt: 3, before: true}, db}
	reg := &codeSequenceRegistry{classes: map[string]api.SideEffectClass{"lookup": api.ReadOnly}}
	calls := []providers.ToolCall{codeCall("script", fiveCalls)}
	h, s := newCodeTestHarness(t, db, queue, reg, nil, calls)
	if _, err := h.SubmitRun(t.Context(), s.Owner, s.ID, "replay", TurnInput{Text: "collect"}); err != nil {
		t.Fatal(err)
	}
	r, err := untilCodeStops(t, h, claimStepTest(t, db, "lost"))
	if !errors.Is(err, errCheckpointIO) || len(reg.executed) != 3 {
		t.Fatal(reg.executed, err)
	}
	if err := db.ReleaseRunLease(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	next, _ := newCodeTestHarness(t, db, queue, reg, nil, calls)
	r, err = untilCodeStops(t, next, claimStepTest(t, db, "replacement"))
	if err != nil || r.Status != store.RunCompleted {
		t.Fatal(r.Status, err)
	}
	got, err := db.GetRun(t.Context(), s.Owner, r.ID)
	// The read that lost its completion receipt executes twice. Its stable
	// operation ID counts once. The outer script also has a logical receipt.
	if err != nil || len(reg.executed) != 6 || got.SelfUsage.ToolCalls != 6 || got.SelfUsage.UnpricedCalls != 2 {
		t.Fatalf("executed=%v usage=%+v err=%v", reg.executed, got.SelfUsage, err)
	}
}

func TestRunUsageVerifierToolsAndInterruptedReceipt(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/chat/completions":
			io.WriteString(w, `{"choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"ALIGNED"}}],"usage":{"prompt_tokens":6,"prompt_tokens_details":{"cached_tokens":2},"completion_tokens":2,"total_tokens":8}}`)
		case "/embeddings":
			io.WriteString(w, `{"data":[{"index":0,"embedding":[1,0]}],"usage":{"prompt_tokens":3,"total_tokens":3}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	endpoint := providers.Endpoint{Protocol: "openai-chat", Model: "fixture", BaseURL: server.URL, Timeout: time.Second, MaxConcurrency: 1,
		Pricing: &providers.TokenPricing{Input: 1_000_000, Cached: 500_000, Output: 2_000_000}}
	chat, err := providers.NewOpenAIHTTP(endpoint, server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	endpoint.Protocol = "openai-embeddings"
	embedding, err := providers.NewOpenAIHTTP(endpoint, server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	endpoint.Pricing.Input = 0 // Both constructed clients must retain their original tariff.
	db := store.NewMemory()
	h, _, s := durableReplicas(t, db, &controlledRuns{RunStore: db}, &fixtures{}, providers.Loopback{})
	h.cfg.Durable = db
	if _, err := h.SubmitRun(t.Context(), s.Owner, s.ID, "meter", TurnInput{Text: "inspect"}); err != nil {
		t.Fatal(err)
	}
	claim := claimStepTest(t, db, "worker")
	ctx, err := h.quotaContext(t.Context(), s, HarnessProfile{AgentID: s.AgentID}, claim, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, wrapped := range []bool{false, true} {
		v := ifc.NewVerifier(func(context.Context, providers.Role) (providers.ChatProvider, error) {
			var p providers.ChatProvider = chat
			if wrapped {
				p = MeteredCompactor(p)
			}
			return p, nil
		})
		ok, err := v.Verify(ctx, []string{"Inspect the record."}, ifc.Proposal{Name: "inspect", Arguments: "{}"})
		if !ok || err != nil {
			t.Fatal(ok, err)
		}
		if err := chargeTool(ctx, "logical-charge"); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := MeteredEmbedding(MeteredEmbedding(embedding)).Embed(ctx, []string{"record"}); err != nil {
		t.Fatal(err)
	}
	errLost := errors.New("stream interrupted")
	p := MeteredCompactor(scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		if err := emit(providers.ChatDelta{Usage: &providers.Usage{InputTokens: 3}}); err != nil {
			return err
		}
		return errLost
	}})
	if err := p.Stream(ctx, providers.ChatRequest{}, func(providers.ChatDelta) error { return nil }); !errors.Is(err, errLost) {
		t.Fatal(err)
	}
	got, err := db.GetRun(t.Context(), s.Owner, claim.ID)
	want := api.RunUsage{InputTokens: 18, CachedTokens: 4, OutputTokens: 4, VerifierCalls: 2, CostMicros: 21, UnpricedCalls: 1, ToolCalls: 1}
	if err != nil || got.SelfUsage != want {
		t.Fatalf("usage=%+v err=%v", got.SelfUsage, err)
	}
	if err := db.ReleaseRunLease(ctx, claim); err != nil {
		t.Fatal(err)
	}
	if err := chargeTool(ctx, "late"); !errors.Is(err, store.ErrStaleLeaseFence) || !errors.Is(err, errCheckpointIO) {
		t.Fatal(err)
	}
}
