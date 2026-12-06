package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type previewFixture struct{ *classifiedFixture }

func (p previewFixture) List(context.Context, api.Scope) ([]providers.ToolDefinition, error) {
	return []providers.ToolDefinition{{Name: "expose_port", Parameters: json.RawMessage(`{"type":"object"}`)}}, nil
}

func TestPreviewToolReceiptCommitsWithJournalAfterTakeover(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	queue := &controlledRuns{RunStore: db, dropToolCommit: true}
	f := previewFixture{&classifiedFixture{fixtures: new(fixtures), class: api.Idempotent}}
	model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		if !slices.ContainsFunc(r.Tools, func(d providers.ToolDefinition) bool { return d.Name == "expose_port" }) {
			return errors.New("missing granted expose_port tool")
		}
		return batch(emit, call("pane", "expose_port", "{}"))
	}}
	a, b, s := durableReplicas(t, db, queue, f.fixtures, model)
	for _, h := range []*DynamicHarness{a, b} {
		h.cfg.Tools = f
		h.cfg.Primary.ComputerAccess = true
		h.cfg.Primary.ToolNames = []string{"expose_port"}
	}
	want := hands.PreviewReceipt{SandboxID: hands.OwnerKey(s.Owner), Port: 5173, Label: "Dashboard", Visibility: "private"}
	var keys []string
	f.invoke = func(ctx context.Context, _ providers.ToolCall) (json.RawMessage, error) {
		keys = append(keys, api.ToolIdempotencyKeyFromContext(ctx))
		return json.Marshal(want)
	}
	r, err := a.SubmitRun(ctx, s.Owner, s.ID, "preview", TurnInput{Text: "Show the web server."})
	if err != nil {
		t.Fatal(err)
	}
	wantKey := api.ToolIdempotencyKey(r.ID, 1, "pane")
	r = claimStepTest(t, db, "A")
	for i := 0; i < 3; i++ {
		r, err = a.ExecuteRunStep(ctx, r)
		if err != nil {
			break
		}
	}
	if !errors.Is(err, errCheckpointIO) {
		t.Fatalf("missing injected commit failure: %v", err)
	}
	read := func() []store.RunEvent {
		evs, e := db.ListRunEvents(ctx, s.Owner, s.ID, 0, 100)
		if e != nil {
			t.Fatal(e)
		}
		return slices.DeleteFunc(evs, func(e store.RunEvent) bool { return e.Type != "agent.preview.ready" })
	}
	if len(read()) != 0 {
		t.Fatal("uncommitted preview became visible")
	}
	if err = db.ReleaseRunLease(ctx, r); err != nil {
		t.Fatal(err)
	}
	r = claimStepTest(t, db, "B")
	if _, err = b.ExecuteRunStep(ctx, r); err != nil {
		t.Fatal(err)
	}
	evs := read()
	if len(evs) != 1 || !slices.Equal(keys, []string{wantKey, wantKey}) {
		t.Fatalf("preview events %d keys %v", len(evs), keys)
	}
	var ev RuntimeEvent
	if err = json.Unmarshal(evs[0].Data, &ev); err != nil || ev.PreviewEvent == nil || ev.PreviewReceipt != want || ev.AgentID != s.AgentID || ev.AgentVersion != s.AgentVersion {
		t.Fatalf("unexpected ready event %+v, %v", ev, err)
	}
}
