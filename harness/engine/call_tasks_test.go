package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestCallTaskPollingStopsAtAgentPublication(t *testing.T) {
	ctx := t.Context()
	repo := store.NewMemory()
	owner := api.Scope{TenantID: "tenant", UserID: "owner"}
	catalog := repo.AgentRegistry()
	agent := "voice-polling"
	if _, err := catalog.Create(ctx, owner, registry.Definition{ID: agent, Archetype: registry.Companion}, registry.Version{SystemPrompt: "first"}); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.Install(ctx, owner, agent, registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	parent, err := repo.OpenAgentSession(ctx, owner, agent, "")
	if err != nil {
		t.Fatal(err)
	}
	lookups := 0
	h := DynamicHarness{cfg: Config{Agents: catalog, CallTaskLookup: func(context.Context, harness.Session, string) (CallTaskStatus, error) {
		lookups++
		return CallTaskStatus{Status: "RUNNING"}, nil
	}}}
	if _, err := h.CallTaskStatus(ctx, parent, "child"); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.Publish(ctx, owner, agent, registry.Version{SystemPrompt: "second"}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.CallTaskStatus(ctx, parent, "child"); !errors.Is(err, api.ErrUnauthorizedForAgent) || lookups != 1 {
		t.Fatalf("stale call polling result %v, lookups %d", err, lookups)
	}
}

func TestCallStatusReadsOnlyTheDelegatedRunsCanonicalAnswer(t *testing.T) {
	ctx := context.Background()
	db := store.NewMemory()
	_, parent, err := db.EnsureDot(ctx, api.Scope{TenantID: "tenant-1", UserID: "shared-name"})
	if err != nil {
		t.Fatal(err)
	}
	answer := "  完成\n\t报告 " + strings.Repeat("好", 300)
	model := scriptModel{next: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		return emit(providers.ChatDelta{Text: answer, FinishReason: "stop"})
	}}
	h, err := NewProfileFixture(Config{Store: db, Durable: &controlledRuns{RunStore: db},
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	origin, err := h.append(ctx, &parent, harness.SessionEvent{Role: api.System, Modality: api.SystemEvent, Text: "Call requested task delegation"})
	if err != nil {
		t.Fatal(err)
	}
	child, err := h.Spawn(ctx, parent, origin, SpawnRequest{OperationID: "call-tool", Task: "write report"})
	if err != nil {
		t.Fatal(err)
	}
	r := claimStepTest(t, db, "worker")
	for i := 0; i < 5 && r.Status == store.RunRunning; i++ {
		r, err = h.ExecuteRunStep(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
	}
	if r.Status != store.RunCompleted {
		t.Fatal(r.Status)
	}
	child, err = db.Get(ctx, parent.Owner, child.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.append(ctx, &child, harness.SessionEvent{Role: api.Assistant, Modality: api.Text, Text: "later and unrelated"}); err != nil {
		t.Fatal(err)
	}
	got, err := h.CallTaskStatus(ctx, parent, child.ID)
	if err != nil || got.RunID != r.ID || got.Status != string(store.RunCompleted) || utf8.RuneCountInString(got.Summary) != 240 ||
		!strings.HasPrefix(got.Summary, "完成 报告 好") || !strings.HasSuffix(got.Summary, "…") {
		t.Fatal(got, err)
	}
	_, other, err := db.EnsureDot(ctx, api.Scope{TenantID: "tenant-2", UserID: parent.Owner.UserID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.CallTaskStatus(ctx, other, child.ID); !errors.Is(err, api.ErrForbidden) && !errors.Is(err, store.ErrNotFound) {
		t.Fatal("foreign task exposed", err)
	}
	impostor := parent
	impostor.ID = child.ID
	if _, err := h.CallTaskStatus(ctx, impostor, child.ID); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("invalid parent accepted", err)
	}
}
