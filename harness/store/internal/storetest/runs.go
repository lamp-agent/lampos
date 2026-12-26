// Package storetest exercises run contracts against independently supplied repositories.
package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

type RunRepository interface {
	contracts.Repository
	contracts.RunStore
}

func ExerciseRunRecovery(t *testing.T, a, b RunRepository, expire func(string)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	o := api.Scope{TenantID: "rack-run", UserID: contracts.NewID()}
	foreign := api.Scope{TenantID: "different-rack", UserID: o.UserID}
	_, session, err := a.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	input := contracts.Run{ID: contracts.NewID(), Owner: o, SessionID: session.ID, Input: json.RawMessage(`{"text":"calculate"}`)}
	r, err := a.CreateRun(ctx, input)
	if err != nil || r.Status != contracts.RunQueued {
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
	if _, err := a.GetRun(ctx, foreign, r.ID); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatal("foreign read", err)
	}
	if _, err := a.CancelRun(ctx, foreign, r.ID); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatal("foreign cancel", err)
	}
	if _, err := a.ListRunEvents(ctx, foreign, r.SessionID, 0, 1); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatal("foreign stream", err)
	}

	claim := func(repo RunRepository, node string, wantID string, epoch uint64) contracts.Run {
		t.Helper()
		x, err := repo.ClaimRun(ctx, node, time.Minute)
		if err != nil || x == nil || x.ID != wantID || x.LeaseEpoch != epoch {
			t.Fatalf("%s claim %+v, %v", node, x, err)
		}
		return *x
	}
	first := claim(a, "node-A", r.ID, 1)
	batch := []contracts.RunEvent{{Type: "text.delta", Data: json.RawMessage(`{"text":"one"}`)}, {Type: "assistant.thinking.delta", Data: json.RawMessage(`{"text":"two"}`)}}
	for _, private := range []string{contracts.NegativeFeedbackEvent, api.BusinessOutcomeEvent} {
		if err := a.AppendRunEvents(ctx, first, append(batch, contracts.RunEvent{Type: private})); !errors.Is(err, api.ErrInvalid) {
			t.Fatal("accepted an invalid batch tail", private, err)
		}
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
	for _, alter := range []func(*contracts.Run){
		func(r *contracts.Run) { r.Owner = foreign },
		func(r *contracts.Run) { r.SessionID = contracts.NewID() },
		func(r *contracts.Run) { r.DotID = contracts.NewID() },
		func(r *contracts.Run) { r.LeaseOwner = "unassigned-node" },
		func(r *contracts.Run) { r.LeaseEpoch++ },
	} {
		wrong := first
		alter(&wrong)
		if err := b.MarkPersonalComputerUsed(ctx, wrong); !errors.Is(err, contracts.ErrStaleLeaseFence) {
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
	secondInput.ID = contracts.NewID()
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
	user := harness.SessionEvent{ID: contracts.NewID(), Role: api.User, Modality: api.Text, Text: "calculate"}
	bad := user
	bad.ID = contracts.NewID()
	bad.Text = ""
	step := contracts.RunStep{Status: contracts.RunRunning, Checkpoint: json.RawMessage(`{"step":1}`), Events: []harness.SessionEvent{user, bad},
		Stream: []contracts.RunEvent{{Type: "model.delta", Data: json.RawMessage(`{"text":"one"}`)}}}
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

	expire(updated.ID)
	checkStale := func(r contracts.Run) {
		t.Helper()
		_, writeErr := a.CommitRunStep(ctx, r, contracts.RunStep{Status: contracts.RunCompleted})
		for _, err := range []error{
			a.CheckRunLease(ctx, r), a.MarkPersonalComputerUsed(ctx, r), a.RenewRunLease(ctx, r, time.Minute), a.ReleaseRunLease(ctx, r),
			a.AppendRunEvent(ctx, r, contracts.RunEvent{Type: "late"}), a.AppendRunEvents(ctx, r, batch), writeErr,
		} {
			if !errors.Is(err, contracts.ErrStaleLeaseFence) {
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
	child, err := harness.Spawn(session, user, contracts.NewID())
	if err != nil {
		t.Fatal(err)
	}
	childInput := contracts.Run{ID: contracts.NewID(), Owner: o, SessionID: child.ID, Input: json.RawMessage(`{"text":"child"}`), Mode: harness.Queued}
	if _, err := a.CreateChildRun(contracts.WithRunFence(ctx, updated), child, childInput); !errors.Is(err, contracts.ErrStaleLeaseFence) {
		t.Fatal("expired parent spawned", err)
	}
	if _, err := a.Get(ctx, o, child.ID); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatal("orphaned child", err)
	}
	childRun, err := b.CreateChildRun(contracts.WithRunFence(ctx, peer), child, childInput)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.CreateChildRun(contracts.WithRunFence(ctx, peer), child, childInput); err != nil {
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

	answer := harness.SessionEvent{ID: contracts.NewID(), Role: api.Assistant, Modality: api.Text, Text: "one", InputTokens: 24, CachedPromptTokens: 16}
	finished, err := b.CommitRunStep(ctx, peer, contracts.RunStep{Status: contracts.RunCompleted, ExpectedHead: 1, Events: []harness.SessionEvent{answer}, Stream: []contracts.RunEvent{{Type: "model.final"}}})
	if err != nil || finished.CheckpointStep != 2 || finished.Status != contracts.RunCompleted || finished.CachedPromptTokens != 16 {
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
