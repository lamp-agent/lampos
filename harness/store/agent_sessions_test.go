package store

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func TestMemoryAgentSessions(t *testing.T) {
	m := NewMemory()
	exerciseAgentSessions(t, m, m.AgentRegistry())
}

func TestPostgresAgentSessions(t *testing.T) {
	p, _ := isolatedDispatchPools(t)
	exerciseAgentSessions(t, p, p.AgentRegistry())
}

func exerciseAgentSessions(t *testing.T, db Repository, catalog registry.Store) {
	t.Helper()
	ctx := t.Context()
	o := api.Scope{TenantID: "session-agents-" + newID(), UserID: "owner"}
	d, primary, err := db.EnsureDot(ctx, o)
	if err != nil || primary.AgentID != api.DefaultAgentID || primary.AgentVersion != 1 {
		t.Fatal("default primary", primary, err)
	}
	seeds, err := registry.Builtins()
	if err != nil {
		t.Fatal(err)
	}
	if err = catalog.Seed(ctx, seeds); err != nil {
		t.Fatal(err)
	}
	ids := []string{"peer-" + newID(), "special-" + newID()}
	for i, archetype := range []string{registry.Companion, registry.TaskSpecialist} {
		_, err := catalog.Create(ctx, o, registry.Definition{ID: ids[i], Visibility: registry.Private, Archetype: archetype}, registry.Version{SystemPrompt: "first blueprint"})
		if err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	var companions [8]harness.Session
	for i := range companions {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := db.OpenAgentSession(ctx, o, ids[0], "")
			if err != nil {
				t.Error(err)
			}
			companions[i] = s
		}()
	}
	wg.Wait()
	for _, s := range companions {
		if s.Kind != harness.Primary || s.ID == primary.ID || s.ID != companions[0].ID || s.DotID != d.ID || s.AgentID != ids[0] {
			t.Fatal("companion singleton", s)
		}
	}
	b, err := catalog.Resolve(ctx, o, ids[0], 1)
	if err != nil || b.Binding.PrimarySessionID != companions[0].ID {
		t.Fatal("binding", b.Binding, err)
	}
	_, defaultAgain, err := db.EnsureDot(ctx, o)
	if err != nil || defaultAgain.ID != primary.ID {
		t.Fatal("default changed", defaultAgain, err)
	}
	key := newID()
	first, err := db.OpenAgentSession(ctx, o, ids[1], "work", key)
	if err != nil || first.ID != key || first.AgentVersion != 1 || first.Kind != harness.Task {
		t.Fatal(first, err)
	}
	if _, err = catalog.Publish(ctx, o, ids[1], registry.Version{SystemPrompt: "second blueprint"}); err != nil {
		t.Fatal(err)
	}
	second, err := db.OpenAgentSession(ctx, o, ids[1], "new")
	if err != nil || second.AgentVersion != 2 || second.ID == first.ID {
		t.Fatal(second, err)
	}
	retry, err := db.OpenAgentSession(ctx, o, ids[1], "work", key)
	if err != nil || retry.AgentVersion != 2 || retry.ID != first.ID {
		t.Fatal(retry, err)
	}
	before, err := db.Get(ctx, o, first.ID)
	if err != nil || before.AgentVersion != 2 {
		t.Fatal(before, err)
	}
	tasks, err := db.ListTasks(ctx, o, "", 10)
	if err != nil || len(tasks) != 2 {
		t.Fatal(tasks, err)
	}
	for _, task := range tasks {
		if task.AgentID != ids[1] || task.AgentVersion != 2 {
			t.Fatalf("listed stale task %+v", task)
		}
	}
	if views, ok := db.(WorkbenchHistoryStore); ok {
		windows, err := views.WorkbenchTasks(ctx, o, "", 10)
		if err != nil || len(windows) != len(tasks) {
			t.Fatal(windows, err)
		}
		for _, row := range windows {
			if row.Session.AgentVersion != 2 {
				t.Fatalf("stale workbench task %+v", row.Session)
			}
		}
	}
	foreign := api.Scope{TenantID: o.TenantID + "-other", UserID: o.UserID}
	if _, err = db.OpenAgentSession(ctx, foreign, ids[1], "foreign", key); err == nil {
		t.Fatal("foreign specialist session admitted")
	}
	if runs, ok := db.(RunStore); ok {
		origin, err := db.AppendEvent(ctx, harness.SessionEvent{ID: newID(), Owner: o, DotID: d.ID, SessionID: second.ID, Role: api.User, Modality: api.Text, Text: "delegate task"}, 0)
		if err != nil {
			t.Fatal(err)
		}
		second.LastSeq = origin.Seq
		child, err := harness.Spawn(second, origin, newID())
		if err != nil {
			t.Fatal(err)
		}
		request := Run{ID: newID(), Owner: o, SessionID: child.ID, Mode: harness.Queued, Input: []byte(`{"text":"queued work"}`)}
		firstRun, err := runs.CreateChildRun(ctx, child, request)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = catalog.Publish(ctx, o, second.AgentID, registry.Version{SystemPrompt: "third blueprint"}); err != nil {
			t.Fatal(err)
		}
		if _, err = runs.CreateChildRun(ctx, child, request); !errors.Is(err, api.ErrConflict) {
			t.Fatalf("stale pending delegation retried: %v", err)
		}
		now, err := db.Get(ctx, o, child.ID)
		if err != nil || now.AgentVersion != 3 {
			t.Fatalf("queued child did not resolve current revision: %+v %v", now, err)
		}
		if retry, err := runs.CreateChildRun(ctx, now, request); err != nil || retry.ID != firstRun.ID {
			t.Fatalf("current retry created a different run: %+v %v", retry, err)
		}
	}

	origin, err := db.AppendEvent(ctx, harness.SessionEvent{ID: newID(), Owner: o, DotID: d.ID, SessionID: primary.ID, Role: api.User, Modality: api.Text, Text: "delegate"}, primary.LastSeq)
	if err != nil {
		t.Fatal(err)
	}
	primary, err = db.Get(ctx, o, primary.ID)
	if err != nil {
		t.Fatal(err)
	}
	child, err := harness.Spawn(primary, origin, newID())
	if err != nil {
		t.Fatal(err)
	}
	computer, err := catalog.Get(ctx, o, "computer-operator", 0)
	if err != nil {
		t.Fatal(err)
	}
	child.AgentID, child.AgentVersion = computer.Version.AgentID, computer.Version.Version
	child.DelegationCeiling = `{"computer_access":false}`
	if err = db.CreateTask(ctx, child); !errors.Is(err, registry.ErrUnauthorizedForAgent) {
		t.Fatal("personal computer was not installed", err)
	}
	if _, err = catalog.Install(ctx, o, "computer-operator", registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	if err = db.CreateTask(ctx, child); err != nil {
		t.Fatal(err)
	}
	childGot, err := db.Get(ctx, o, child.ID)
	if err != nil || childGot.AgentID != child.AgentID || childGot.AgentVersion != child.AgentVersion || childGot.ParentSessionID != primary.ID || childGot.SpawnedFromEventID != origin.ID ||
		string(contracts.CanonicalJSON([]byte(childGot.DelegationCeiling))) != child.DelegationCeiling {
		t.Fatal(childGot, err)
	}
	target, err := catalog.Get(ctx, o, ids[1], 0)
	if err != nil {
		t.Fatal(err)
	}
	child.ID, child.AgentID, child.AgentVersion = newID(), ids[1], target.Version.Version
	if err = db.CreateTask(ctx, child); !errors.Is(err, registry.ErrUnauthorizedForAgent) {
		t.Fatal("unlisted handoff admitted", err)
	}
}

func TestPostgresQueuedHandoffPreservesAgentAndCeiling(t *testing.T) {
	first, replica := isolatedDispatchPools(t)
	ctx := t.Context()
	o := api.Scope{TenantID: "queued-agent", UserID: newID()}
	d, parent, err := first.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	seeds, err := registry.Builtins()
	if err != nil {
		t.Fatal(err)
	}
	if err = first.AgentRegistry().Seed(ctx, seeds); err != nil {
		t.Fatal(err)
	}
	origin, err := first.AppendEvent(ctx, harness.SessionEvent{ID: newID(), Owner: o, DotID: d.ID, SessionID: parent.ID, Role: api.User, Modality: api.Text, Text: "delegate"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	parent.LastSeq = origin.Seq
	child, err := harness.Spawn(parent, origin, newID())
	if err != nil {
		t.Fatal(err)
	}
	child.AgentID, child.AgentVersion = "deep-researcher", 1
	child.DelegationCeiling = `{"computer_access":false}`
	if _, err = first.AgentRegistry().Install(ctx, o, child.AgentID, registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	create := WithDispatchLimits(ctx, 1, 2)
	run := Run{ID: newID(), Owner: o, SessionID: child.ID, Mode: harness.Queued, Input: []byte(`{"text":"research"}`), Overrides: []byte(child.DelegationCeiling)}
	if _, err := first.CreateChildRun(create, child, run); err != nil {
		t.Fatal(err)
	}
	retry := child
	retry.AgentID = "computer-operator"
	if _, err := replica.CreateChildRun(create, retry, run); !errors.Is(err, api.ErrConflict) {
		t.Fatal("changed agent", err)
	}
	retry = child
	retry.DelegationCeiling = `{"computer_access":true}`
	if _, err := replica.CreateChildRun(create, retry, run); !errors.Is(err, api.ErrConflict) {
		t.Fatal("changed grant", err)
	}
	claim, err := replica.ClaimRun(ctx, "replica", time.Minute)
	if err != nil || claim == nil || claim.ID != run.ID || claim.SessionID != child.ID || string(contracts.CanonicalJSON(claim.Overrides)) != child.DelegationCeiling {
		t.Fatal("worker claim", claim, err)
	}
	current, err := replica.Get(ctx, o, claim.SessionID)
	if err != nil || current.AgentID != child.AgentID || current.AgentVersion != child.AgentVersion || string(contracts.CanonicalJSON([]byte(current.DelegationCeiling))) != child.DelegationCeiling {
		t.Fatal("worker session", current, err)
	}
}
