package engine

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// Check the actual model request at both turn entry points. The discarded
// rows still exist physically and are retained by an existing independent fork.
func TestDurableAndSynchronousTurnsAfterRewind(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	var seen [][]string
	model := scriptModel{next: func(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		var words []string
		for _, msg := range r.Messages {
			if msg.Role == api.User {
				for _, part := range msg.Parts {
					words = append(words, part.Text)
				}
			}
		}
		seen = append(seen, words)
		return finish(emit)
	}}
	h, _, s := durableReplicas(t, db, &controlledRuns{RunStore: db}, &fixtures{}, model)
	for i, query := range []string{"base", "original future"} {
		e := harness.SessionEvent{ID: uuid(), Owner: s.Owner, DotID: s.DotID, SessionID: s.ID, Role: api.User, Modality: api.Text, Text: query}
		if _, err := db.AppendEvent(ctx, e, uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	child, err := db.ForkSession(ctx, s.Owner, s.ID, uuid(), 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.RewindSession(ctx, s.Owner, s.ID, 1); err != nil {
		t.Fatal(err)
	}
	if _, err = h.SubmitRun(ctx, s.Owner, s.ID, "branch-turn", TurnInput{Text: "new future"}); err != nil {
		t.Fatal(err)
	}
	r := claimStepTest(t, db, "A")
	for i := 0; i < 3 && r.Status == store.RunRunning; i++ {
		r, err = h.ExecuteRunStep(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
	}
	if r.Status != store.RunCompleted {
		t.Fatal(r.Status, r.LastError)
	}
	if err = h.RunTurn(ctx, s.Owner, child.ID, TurnInput{Text: "on frozen fork"}, nil); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 2 || !slices.Equal(seen[0], []string{"base", "new future"}) || !slices.Equal(seen[1], []string{"base", "original future", "on frozen fork"}) {
		t.Fatal(seen)
	}
	if _, err = db.RewindSession(ctx, s.Owner, s.ID, 2); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("discarded suffix was revived", err)
	}
}

func TestInheritedViewStateAndRealtimeWriteFence(t *testing.T) {
	ctx := t.Context()
	h, s := setup(t, Config{Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	repo := h.cfg.Store.(*store.Memory)
	inherited := harness.SessionEvent{SourceSessionID: uuid(), Role: api.User, Tool: []byte(`{"lamp_projection":{"mounted":{"ancestor-tool":true},"leases":{},"turn":20}}`)}
	restored, err := h.restore(ctx, s, harness.Window{Events: []harness.SessionEvent{inherited}})
	if err != nil || restored.Mounted["ancestor-tool"] || restored.Turn != 1 {
		t.Fatal("inherited live grant", restored, err)
	}
	if _, err := h.append(ctx, &s, harness.SessionEvent{Role: api.User, Modality: api.Text, Text: "seed"}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.RewindSession(ctx, s.Owner, s.ID, 0); err != nil {
		t.Fatal(err)
	}
	invoked := false
	err = h.withCallWrite(ctx, &s, func(context.Context, *harness.Session) error { invoked = true; return nil })
	if !errors.Is(err, api.ErrConflict) || invoked {
		t.Fatal("stale call wrote into a rewound session", invoked, err)
	}
}

// A companion's fork is archivable and continues to run under its companion
// deployment limits, even after its intermediate parent is archived.
func TestForkUsesRootDeploymentProfileAtEveryGeneration(t *testing.T) {
	ctx := t.Context()
	f := newAgentSpecFixture(t, nil)
	denied := false
	f.h.cfg.Primary.AgentCeiling = &RunOverrides{ToolNames: []string{}, ComputerAccess: &denied}
	f.h.cfg.Primary.MaxSteps = 2
	f.h.cfg.Worker.MaxSteps = 8
	branch := func(s harness.Session) harness.Session {
		t.Helper()
		child, err := f.db.ForkSession(ctx, s.Owner, s.ID, uuid(), 0)
		if err != nil {
			t.Fatal(err)
		}
		return child
	}
	for _, source := range []harness.Session{f.a, f.b} {
		first := branch(source)
		leaf := branch(first)
		if err := f.db.ArchiveTask(ctx, source.Owner, first.ID); err != nil {
			t.Fatal(err)
		}
		fresh, err := f.db.Get(ctx, source.Owner, leaf.ID)
		if err != nil {
			t.Fatal(err)
		}
		if fresh.Kind != harness.Task || fresh.ForkProfileKind != source.Kind {
			t.Fatal(fresh)
		}
		before, err := f.h.ResolveExecutionSpec(ctx, source, RunOverrides{})
		if err != nil {
			t.Fatal(err)
		}
		after, err := f.h.ResolveExecutionSpec(ctx, fresh, RunOverrides{})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(before.ToolNames, after.ToolNames) || before.MaxSteps != after.MaxSteps || before.ComputerAccess != after.ComputerAccess || before.ModelRole != after.ModelRole {
			t.Fatal("changed deployment policy", before, after)
		}
		if source.Kind == harness.Primary && (len(after.ToolNames) != 0 || after.MaxSteps != 2) {
			t.Fatal("lost primary ceiling", after)
		}
	}
}
