package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestQuotaStopsDurableInferenceAndPublishesTypedFailure(t *testing.T) {
	db := store.NewMemory()
	model := scriptModel{next: func(context.Context, providers.ChatRequest, func(providers.ChatDelta) error) error {
		t.Fatal("quota-exceeding inference reached provider")
		return nil
	}}
	h, _, session := durableReplicas(t, db, &controlledRuns{RunStore: db}, &fixtures{}, model)
	h.cfg.QuotaLimits = quota.Limits{AppDailyTokens: 1}
	if _, err := h.SubmitRun(t.Context(), session.Owner, session.ID, "limited", TurnInput{Text: "answer"}); err != nil {
		t.Fatal(err)
	}
	r, err := untilCodeStops(t, h, claimStepTest(t, db, "worker"))
	if err != nil || r.Status != store.RunFailed || r.LastError != "quota_exceeded" {
		t.Fatal(r.Status, r.LastError, err)
	}
	events, err := db.ListRunEvents(t.Context(), session.Owner, session.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range events {
		if e.Type == "turn.failed" {
			var got RuntimeEvent
			if err := json.Unmarshal(e.Data, &got); err != nil || got.Code != "quota_exceeded" {
				t.Fatal(got, err)
			}
			return
		}
	}
	t.Fatal("missing terminal journal event")
}

func TestQuotaNegotiatesCompletionAndKeepsUncertainHold(t *testing.T) {
	m := &runMeter{ledger: quota.NewMemory(), scope: quota.Scope{Tenant: "tenant", Agent: "agent", User: "user", Run: "run", CreatedAt: time.Now()}, limits: quota.Limits{MaxRunTokens: 1011, MaxPromptTokens: 1000, MaxCompletionTokens: 8}}
	ctx := context.WithValue(t.Context(), meterKey{}, m)
	var caps []int64
	disconnect := errors.New("lost response")
	model := meteredChat{scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		caps = append(caps, req.MaxCompletionTokens)
		if len(caps) == 2 {
			return disconnect
		}
		// Cached input is a subset of input, even with repeated cumulative snapshots.
		u := providers.Usage{InputTokens: 6, OutputTokens: 2, CachedPromptTokens: 2, TotalTokens: 8}
		for range 2 {
			if err := emit(providers.ChatDelta{Usage: &u}); err != nil {
				return err
			}
		}
		return finish(emit)
	}}}
	run := func() error {
		return model.Stream(ctx, providers.ChatRequest{}, func(providers.ChatDelta) error { return nil })
	}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	if err := run(); !errors.Is(err, disconnect) {
		t.Fatal(err)
	}
	if err := run(); !errors.Is(err, api.ErrQuotaExceeded) {
		t.Fatal(err)
	}
	if !slices.Equal(caps, []int64{8, 3}) {
		t.Fatal(caps)
	}
}

func TestQuotaCodeModeAcrossCrashCountsOnlyLiveLogicalCalls(t *testing.T) {
	db := store.NewMemory()
	queue := &crashCodeStore{RunStore: db, crashAt: 1}
	reg := &codeSequenceRegistry{classes: map[string]api.SideEffectClass{"lookup": api.ReadOnly}}
	calls := []providers.ToolCall{codeCall("script", fiveCalls)}
	one, s := newCodeTestHarness(t, db, queue, reg, nil, calls)
	two, _ := newCodeTestHarness(t, db, queue, reg, nil, calls)
	for _, h := range []*DynamicHarness{one, two} {
		h.cfg.Quota = one.cfg.Quota
		h.cfg.QuotaLimits = quota.Limits{MaxRunToolCalls: 3}
	}
	if _, err := one.SubmitRun(t.Context(), s.Owner, s.ID, "script", TurnInput{Text: "collect"}); err != nil {
		t.Fatal(err)
	}
	r, err := untilCodeStops(t, one, claimStepTest(t, db, "first"))
	if !errors.Is(err, errCheckpointIO) || !slices.Equal(reg.executed, []int{1}) {
		t.Fatal(err, reg.executed)
	}
	if err := db.ReleaseRunLease(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	r, err = untilCodeStops(t, two, claimStepTest(t, db, "rescuer"))
	if err != nil || r.Status != store.RunFailed || r.LastError != "quota_exceeded" || !slices.Equal(reg.executed, []int{1, 2}) {
		t.Fatal(r.Status, r.LastError, err, reg.executed)
	}
}

func TestRealtimeSharesOneToolBudgetAcrossBatches(t *testing.T) {
	ops := &fixtures{}
	p := DefaultPrimaryProfile()
	p.ToolNames = []string{"inspect"}
	wire := &testStream{events: make(chan providers.RealtimeEvent, 3)}
	h, s := setup(t, Config{
		Primary: p, Tools: ops, QuotaLimits: quota.Limits{MaxRunToolCalls: 1},
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
			return providers.Loopback{}, nil
		},
		Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
			return &realtimeFixture{stream: wire}, nil
		},
	})
	for _, id := range []string{"first", "first", "second"} {
		c := call(id, "inspect", "{}")
		wire.events <- providers.RealtimeEvent{Kind: providers.ToolCallReady, ToolCall: &c}
	}
	close(wire.events)
	err := (StreamDriver{h}).Run(t.Context(), CallRequest{Owner: s.Owner, SessionID: s.ID, CallID: uuid(), Mode: providers.Voice}, &testStream{})
	if !errors.Is(err, api.ErrQuotaExceeded) || ops.ops.Load() != 1 || len(wire.sent) != 2 {
		t.Fatalf("quota result %v, adapter calls %d, submitted results %d", err, ops.ops.Load(), len(wire.sent))
	}
}

func TestRealtimeChecksInferenceCeilingsBeforeProviderAccess(t *testing.T) {
	for _, limits := range []quota.Limits{{MaxRunTokens: 100}, {MaxRunSteps: 3}} {
		calls := 0
		h, s := setup(t, Config{
			QuotaLimits: limits,
			Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
				return providers.Loopback{}, nil
			},
			Realtime: func(context.Context, providers.Role) (providers.RealtimeProvider, error) {
				calls++
				return nil, errors.New("unexpected provider request")
			},
		})
		err := (StreamDriver{h}).Run(t.Context(), CallRequest{Owner: s.Owner, SessionID: s.ID, CallID: uuid(), Mode: providers.Video}, &testStream{})
		if !errors.Is(err, api.ErrQuotaExceeded) || calls != 0 {
			t.Fatalf("limits %+v, provider requests %d, error %v", limits, calls, err)
		}
	}
}

func TestQuotaCannotUnderreserveLongInputsOrUnpricedMedia(t *testing.T) {
	ctx := context.WithValue(t.Context(), meterKey{}, &runMeter{ledger: quota.NewMemory(), scope: quota.Scope{Tenant: "t", Agent: "a", User: "u", Run: "r", CreatedAt: time.Now()}, limits: quota.Limits{MaxRunTokens: 16000, MaxPromptTokens: 1}})
	model := meteredChat{scriptModel{next: func(context.Context, providers.ChatRequest, func(providers.ChatDelta) error) error {
		t.Fatal("unfunded request reached provider")
		return nil
	}}}
	for _, r := range []providers.ChatRequest{
		{Messages: []providers.Message{{Parts: []providers.Part{{Text: strings.Repeat("x", 16000)}}}}},
		{Tools: []providers.ToolDefinition{{Name: "long", Description: strings.Repeat("x", 16000)}}},
		{Messages: []providers.Message{{Parts: []providers.Part{{ImageURL: "https://example.invalid/image"}}}}},
	} {
		if err := model.Stream(ctx, r, func(providers.ChatDelta) error { return nil }); !errors.Is(err, api.ErrQuotaExceeded) {
			t.Fatal(err)
		}
	}
}

func TestQuotaGroupBillingUsesVerifiedHumanOrScopedServiceOwner(t *testing.T) {
	h := &DynamicHarness{cfg: Config{Quota: quota.NewMemory(), QuotaLimits: quota.Limits{UserDailyTokens: 100}}}
	session := harness.Session{AppID: "im", Owner: api.Scope{TenantID: "app.im", UserID: "service-account"}}
	p := HarnessProfile{AgentID: "assistant"}
	for _, test := range []struct{ kind, user string }{{"HUMAN", "member-17"}, {"AGENT", "service-account"}, {"SYSTEM", "service-account"}} {
		actor := api.Participant{ActorType: test.kind, ActorID: "member-17"}
		ctx, err := h.quotaContext(t.Context(), session, p, store.Run{ID: "run", CreatedAt: time.Now()}, &actor)
		if err != nil || meter(ctx).scope.User != test.user || meter(ctx).scope.App != session.AppID {
			t.Fatal(test, err)
		}
	}
}

func TestQuotaClippedProviderLengthReportsTypedFailure(t *testing.T) {
	m := &runMeter{ledger: quota.NewMemory(), scope: quota.Scope{Tenant: "t", Agent: "a", User: "u", Run: "r", CreatedAt: time.Now()}, limits: quota.Limits{MaxRunTokens: 1001, MaxPromptTokens: 1000, MaxCompletionTokens: 8}}
	ctx := context.WithValue(t.Context(), meterKey{}, m)
	model := meteredChat{scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		if r.MaxCompletionTokens != 1 {
			t.Fatal(r.MaxCompletionTokens)
		}
		return emit(providers.ChatDelta{FinishReason: "length", Usage: &providers.Usage{InputTokens: 995, OutputTokens: 1}})
	}}}
	if err := model.Stream(ctx, providers.ChatRequest{}, func(providers.ChatDelta) error { return nil }); !errors.Is(err, api.ErrQuotaExceeded) {
		t.Fatal(err)
	}
}
