package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

type runRepository interface {
	Repository
	RunStore
}

func TestMemoryRunRecovery(t *testing.T) {
	s := NewMemory()
	exerciseRunRecovery(t, s, s, func(r Run) {
		s.mu.Lock()
		defer s.mu.Unlock()
		record := s.runs[r.ID]
		record.LeaseExpiresAt = time.Now().Add(-time.Second)
		s.runs[r.ID] = record
	})
}

func TestMemoryLeaseUsesElapsedTimeForClaimAndRenewal(t *testing.T) {
	ctx := t.Context()
	m := NewMemory()
	owner := api.Scope{TenantID: "lease-clock", UserID: newID()}
	_, session, err := m.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	row, err := m.CreateRun(ctx, Run{ID: newID(), Owner: owner, SessionID: session.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := m.ClaimRun(ctx, "worker", 15*time.Second)
	if err != nil || claim == nil {
		t.Fatal(claim, err)
	}
	check := func() {
		t.Helper()
		deadline := m.runs[row.ID].LeaseExpiresAt
		// Round(0) only strips the monotonic reading. Having one on each
		// side of Before/After makes a host wall-clock jump immaterial.
		if deadline == deadline.Round(0) {
			t.Fatal("internal lease deadline lost its monotonic reading")
		}
		out, err := m.GetRun(ctx, owner, row.ID)
		if err != nil || out.LeaseExpiresAt.Location() != time.UTC || !out.LeaseExpiresAt.Equal(deadline) {
			t.Fatal("public UTC deadline does not match the lease", err)
		}
		if err := m.CheckRunLease(ctx, out); err != nil {
			t.Fatal("a serialized claim should use the store's deadline", err)
		}
	}
	check()
	if err = m.RenewRunLease(ctx, *claim, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	check()
}

func TestPostgresRunRecovery(t *testing.T) {
	a, b := isolatedDispatchPools(t)
	exerciseRunRecovery(t, a, b, func(r Run) {
		expireCrashTestLease(t, a, r.ID)
	})
}

func exerciseRunRecovery(t *testing.T, a, b runRepository, expire func(Run)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	o := api.Scope{TenantID: "rack-run", UserID: newID()}
	foreign := api.Scope{TenantID: "different-rack", UserID: o.UserID}
	_, session, err := a.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	input := Run{ID: newID(), Owner: o, SessionID: session.ID, Input: json.RawMessage(`{"text":"calculate"}`)}
	r, err := a.CreateRun(ctx, input)
	if err != nil || r.Status != RunQueued {
		t.Fatal(r, err)
	}
	if replay, err := b.CreateRun(ctx, input); err != nil || replay.ID != r.ID {
		t.Fatal("idempotent submit", replay, err)
	}
	changed := input
	changed.Input = json.RawMessage(`{"text":"changed"}`)
	if _, err := b.CreateRun(ctx, changed); !errors.Is(err, api.ErrConflict) {
		t.Fatal("conflicting retry", err)
	}
	if _, err := a.GetRun(ctx, foreign, r.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("foreign read", err)
	}
	if _, err := a.CancelRun(ctx, foreign, r.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("foreign cancel", err)
	}
	if _, err := a.ListRunEvents(ctx, foreign, r.SessionID, 0, 1); !errors.Is(err, ErrNotFound) {
		t.Fatal("foreign stream", err)
	}

	claim := func(repo runRepository, node string, wantID string, epoch uint64) Run {
		t.Helper()
		x, err := repo.ClaimRun(ctx, node, time.Minute)
		if err != nil || x == nil || x.ID != wantID || x.LeaseEpoch != epoch {
			t.Fatalf("%s claim %+v, %v", node, x, err)
		}
		return *x
	}
	first := claim(a, "node-A", r.ID, 1)
	batch := []RunEvent{{Type: "text.delta", Data: json.RawMessage(`{"text":"one"}`)}, {Type: "assistant.thinking.delta", Data: json.RawMessage(`{"text":"two"}`)}}
	if err := a.AppendRunEvents(ctx, first, append(batch, RunEvent{Type: negativeFeedbackEvent})); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("accepted an invalid batch tail", err)
	}
	if err := a.AppendRunEvents(ctx, first, batch); err != nil {
		t.Fatal(err)
	}
	// Only the queued and claimed statuses precede the successful batch.
	// No prefix from the rejected batch may have reached a second reader.
	rows, err := b.ListRunEvents(ctx, o, session.ID, 2, 10)
	if err != nil || len(rows) != len(batch) {
		t.Fatal("non-atomic batch", rows, err)
	}
	for i, event := range rows {
		if event.Seq != uint64(3+i) || event.RunID != first.ID || event.Type != batch[i].Type {
			t.Fatalf("unexpected journal row %d: %+v", i, event)
		}
	}
	if first.PersonalComputerUsed {
		t.Fatal("fresh text run unexpectedly requested a computer")
	}
	for _, alter := range []func(*Run){
		func(r *Run) { r.Owner = foreign },
		func(r *Run) { r.SessionID = newID() },
		func(r *Run) { r.DotID = newID() },
		func(r *Run) { r.LeaseOwner = "unassigned-node" },
		func(r *Run) { r.LeaseEpoch++ },
	} {
		wrong := first
		alter(&wrong)
		if err := b.MarkPersonalComputerUsed(ctx, wrong); !errors.Is(err, ErrStaleLeaseFence) {
			t.Fatal("invalid worker set personal computer intent", err)
		}
	}
	for range 2 {
		if err := a.MarkPersonalComputerUsed(ctx, first); err != nil {
			t.Fatal(err)
		}
	}
	observed, err := b.GetRun(ctx, o, first.ID)
	if err != nil || !observed.PersonalComputerUsed {
		t.Fatal(observed, err)
	}
	secondInput := input
	secondInput.ID = newID()
	queued, err := b.CreateRun(ctx, secondInput)
	if err != nil {
		t.Fatal(err)
	}
	if next, err := b.ClaimRun(ctx, "node-B", time.Minute); err != nil || next != nil {
		t.Fatal("overtook session FIFO", next, err)
	}
	if err := a.RenewRunLease(ctx, first, time.Minute); err != nil {
		t.Fatal(err)
	}
	user := harness.SessionEvent{ID: newID(), Role: api.User, Modality: api.Text, Text: "calculate"}
	bad := user
	bad.ID = newID()
	bad.Text = ""
	step := RunStep{Status: RunRunning, Checkpoint: json.RawMessage(`{"step":1}`), Events: []harness.SessionEvent{user, bad},
		Stream: []RunEvent{{Type: "model.delta", Data: json.RawMessage(`{"text":"one"}`)}}}
	if _, err := a.CommitRunStep(ctx, first, step); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("accepted partially invalid step", err)
	}
	s, err := a.Get(ctx, o, session.ID)
	if err != nil || s.LastSeq != 0 {
		t.Fatal("partial event committed", s, err)
	}
	step.Events = step.Events[:1]
	updated, err := a.CommitRunStep(ctx, first, step)
	if err != nil || updated.CheckpointStep != 1 || updated.LeaseEpoch != 1 {
		t.Fatal(updated, err)
	}
	if _, err := a.CommitRunStep(ctx, first, step); !errors.Is(err, api.ErrConflict) {
		t.Fatal("replayed old step", err)
	}

	expire(updated)
	checkStale := func(r Run) {
		t.Helper()
		_, writeErr := a.CommitRunStep(ctx, r, RunStep{Status: RunCompleted})
		for _, err := range []error{
			a.CheckRunLease(ctx, r), a.MarkPersonalComputerUsed(ctx, r), a.RenewRunLease(ctx, r, time.Minute), a.ReleaseRunLease(ctx, r),
			a.AppendRunEvent(ctx, r, RunEvent{Type: "late"}), a.AppendRunEvents(ctx, r, batch), writeErr,
		} {
			if !errors.Is(err, ErrStaleLeaseFence) {
				t.Fatal("stale worker mutated state", err)
			}
		}
	}
	checkStale(updated) // Expiry alone suffices, including before a peer wins.
	peer := claim(b, "node-B", r.ID, 2)
	checkStale(updated)
	if peer.CheckpointStep != 1 || !json.Valid(peer.Checkpoint) || !peer.PersonalComputerUsed {
		t.Fatal("lost checkpoint", peer)
	}
	session.LastSeq = 1
	user.Seq = 1
	user.Owner = o
	user.DotID = session.DotID
	user.SessionID = session.ID
	child, err := harness.Spawn(session, user, newID())
	if err != nil {
		t.Fatal(err)
	}
	childInput := Run{ID: newID(), Owner: o, SessionID: child.ID, Input: json.RawMessage(`{"text":"child"}`), Mode: harness.Queued}
	if _, err := a.CreateChildRun(WithRunFence(ctx, updated), child, childInput); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatal("expired parent spawned", err)
	}
	if _, err := a.Get(ctx, o, child.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("orphaned child", err)
	}
	childRun, err := b.CreateChildRun(WithRunFence(ctx, peer), child, childInput)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.CreateChildRun(WithRunFence(ctx, peer), child, childInput); err != nil {
		t.Fatal("child retry", err)
	}
	if err := b.ArchiveTask(ctx, o, child.ID); !errors.Is(err, api.ErrConflict) {
		t.Fatal("archived queued work", err)
	}
	if _, err := b.CancelRun(ctx, o, childRun.ID); err != nil {
		t.Fatal(err)
	}
	if err := b.ArchiveTask(ctx, o, child.ID); err != nil {
		t.Fatal(err)
	}

	answer := harness.SessionEvent{ID: newID(), Role: api.Assistant, Modality: api.Text, Text: "one", InputTokens: 24, CachedPromptTokens: 16}
	finished, err := b.CommitRunStep(ctx, peer, RunStep{Status: RunCompleted, ExpectedHead: 1, Events: []harness.SessionEvent{answer}, Stream: []RunEvent{{Type: "model.final"}}})
	if err != nil || finished.CheckpointStep != 2 || finished.Status != RunCompleted || finished.CachedPromptTokens != 16 {
		t.Fatal(finished, err)
	}
	switched := claim(b, "node-B", queued.ID, 1)
	if switched.PersonalComputerUsed {
		t.Fatal("new run inherited the previous run's computer intent")
	}
	if _, err := a.CancelRun(ctx, o, switched.ID); err != nil {
		t.Fatal(err)
	}
	checkStale(switched)
	s, err = b.Get(ctx, o, session.ID)
	if err != nil || s.LastSeq != 2 {
		t.Fatal("canonical head", s, err)
	}
	all, err := b.ListRunEvents(ctx, o, session.ID, 0, 200)
	if err != nil {
		t.Fatal(err)
	}
	prefix, err := a.ListRunEvents(ctx, o, session.ID, 0, 3)
	if err != nil || len(prefix) != 3 {
		t.Fatal(prefix, err)
	}
	tail, err := b.ListRunEvents(ctx, o, session.ID, 3, 200)
	if err != nil || len(tail) == 0 || len(all) != 3+len(tail) {
		t.Fatal("stream cursor", tail, err)
	}
	deltas, finals := 0, 0
	for i, e := range append(prefix, tail...) {
		if e.Seq != uint64(i+1) || e.Type != all[i].Type || e.RunID != all[i].RunID {
			t.Fatalf("cursor gap at %d: %+v", i, e)
		}
		if e.Type == "model.delta" {
			deltas++
		}
		if e.Type == "model.final" {
			finals++
		}
	}
	if deltas != 1 || finals != 1 {
		t.Fatal("duplicated or missing step events", deltas, finals)
	}
}
