package store

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
)

type generationRepo interface {
	Repository
	LineageStore
	rewind.TimelineStore
	canvas.Store
}

func TestMutationGeneration(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		m := NewMemory()
		exerciseMutationGeneration(t, m, m)
	})
	t.Run("postgres", func(t *testing.T) {
		exerciseMutationGeneration(t, NewPostgres(postgresTestPool(t)), NewPostgres(postgresTestPool(t)))
	})
}

func TestPostgresMemoryProjectionEpochsCommitWithEvidence(t *testing.T) {
	ctx := t.Context()
	writer := postgresTestPool(t)
	reader := NewPostgres(postgresTestPool(t))
	owner := api.Scope{TenantID: newID(), UserID: "weaver"}
	_, s, err := reader.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	check := func(expected uint64) {
		t.Helper()
		gen, usable, err := reader.MutationGeneration(ctx, owner, s.ID)
		if err != nil || !usable || gen != expected {
			t.Fatalf("mutation generation=%d, expected %d, usable=%t: %v", gen, expected, usable, err)
		}
		memory, err := reader.MemoryGeneration(ctx, s)
		if err != nil || memory != expected {
			t.Fatalf("memory generation=%d, expected %d: %v", memory, expected, err)
		}
	}
	const core = `INSERT INTO user_core_memory_blocks(user_id,content,token_count,version)
		SELECT user_id,'fact',4,1 FROM dots WHERE id=$1`
	tx, err := writer.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, core, s.DotID); err != nil {
		t.Fatal(err)
	}
	check(0)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	check(0)
	for i, change := range []struct{ statement, id string }{
		{core, s.DotID},
		{"UPDATE user_core_memory_blocks SET version=version+1 WHERE user_id=(SELECT user_id FROM dots WHERE id=$1)", s.DotID},
		{"DELETE FROM user_core_memory_blocks WHERE user_id=(SELECT user_id FROM dots WHERE id=$1)", s.DotID},
		{"INSERT INTO episodic_digests(session_id,start_seq,end_seq,content,start_at,end_at) VALUES($1,1,1,'digest',now(),now())", s.ID},
		{"UPDATE episodic_digests SET content='summary' WHERE session_id=$1", s.ID},
		{"DELETE FROM episodic_digests WHERE session_id=$1", s.ID},
	} {
		if _, err := writer.ExecContext(ctx, change.statement, change.id); err != nil {
			t.Fatal(err)
		}
		check(uint64(i + 1))
	}
}

func exerciseMutationGeneration(t *testing.T, a, b generationRepo) {
	t.Helper()
	ctx := t.Context()
	o := api.Scope{TenantID: newID(), UserID: "owner"}
	foreign := api.Scope{TenantID: newID(), UserID: o.UserID}
	_, s, err := a.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	_, other, err := a.EnsureDot(ctx, foreign)
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := a.ForkSession(ctx, o, s.ID, newID(), 0)
	if err != nil {
		t.Fatal(err)
	}
	reader := &Cached{Repository: b}
	read := func(sid string, usable bool) uint64 {
		t.Helper()
		gen, ok, err := reader.MutationGeneration(ctx, o, sid)
		if err != nil || ok != usable {
			t.Fatalf("generation %d usable=%v, expected %v: %v", gen, ok, usable, err)
		}
		return gen
	}
	initial := read(s.ID, true)
	if _, ok, err := b.MutationGeneration(ctx, foreign, s.ID); !errors.Is(err, ErrNotFound) || ok {
		t.Fatal("foreign owner read generation", err)
	}
	if _, err := a.BeginMutation(ctx, foreign, s.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("foreign owner blocked speculation", err)
	}
	const writers = 8
	type reservation struct {
		done func(context.Context) error
		err  error
	}
	ch := make(chan reservation, writers)
	for i := range writers {
		node := []MutationStore{a, reader}[i%2]
		go func() {
			done, err := node.BeginMutation(ctx, o, s.ID)
			ch <- reservation{done, err}
		}()
	}
	var release []func(context.Context) error
	for range writers {
		res := <-ch
		if res.err != nil {
			t.Fatal(res.err)
		}
		release = append(release, res.done)
	}
	if gen := read(sibling.ID, false); gen != initial+writers {
		t.Fatalf("concurrent writes lost an increment: %d -> %d", initial, gen)
	}
	if gen, ok, err := b.MutationGeneration(ctx, foreign, other.ID); err != nil || !ok || gen != 0 {
		t.Fatal("unrelated owner lost speculation", err)
	}
	for i, finish := range slices.Backward(release) {
		if err := finish(ctx); err != nil {
			t.Fatal(err)
		}
		if err := finish(ctx); err != nil {
			t.Fatal("repeat completion", err)
		}
		if got := read(sibling.ID, i == 0); got != initial+2*writers-uint64(i) {
			t.Fatalf("incorrect concurrent release count: %d", got)
		}
	}
	before := read(s.ID, true)
	key := api.ToolIdempotencyKey(newID(), 1, "command")
	if err := a.BeginJobMutation(ctx, o, sibling.ID, key); err != nil {
		t.Fatal(err)
	}
	if err := b.BeginJobMutation(ctx, o, sibling.ID, key); err != nil {
		t.Fatal("failed reattachment", err)
	}
	if err := b.FinishJobMutation(ctx, o, s.ID, key); err != nil {
		t.Fatal(err)
	}
	if err := a.FinishJobMutation(ctx, foreign, sibling.ID, key); !errors.Is(err, ErrNotFound) {
		t.Fatal("wrong tenant reached owner marker", err)
	}
	if gen := read(s.ID, false); gen != before+1 {
		t.Fatal("reattachment replayed a mutation or released another session")
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if err := b.FinishJobMutation(canceled, o, sibling.ID, key); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled completion", err)
	}
	read(s.ID, false)
	if err := b.FinishJobMutation(ctx, o, sibling.ID, key); err != nil {
		t.Fatal(err)
	}
	epoch := read(s.ID, true)
	if epoch != before+2 {
		t.Fatal("remote receipt did not advance generation")
	}
	changed := func(action string) {
		t.Helper()
		next := read(sibling.ID, true)
		if next <= epoch {
			t.Fatalf("%s was invisible to a sibling", action)
		}
		epoch = next
	}
	fact := harness.Memory{ID: newID(), Owner: o, DotID: s.DotID, Fact: "global fact", Scope: harness.UserGlobal}
	if err := a.Put(ctx, fact); err != nil {
		t.Fatal(err)
	}
	changed("memory insert")
	fact.Fact = "updated"
	if err := b.Put(ctx, fact); err != nil {
		t.Fatal(err)
	}
	changed("memory update")
	actor := canvas.Actor{Type: canvas.User, ID: o.UserID, AgentID: s.AgentID, AgentVersion: s.AgentVersion}
	edit := canvas.Edit{OperationID: newID(), CanvasID: newID(), Action: "create", Title: "Plan", Kind: "markdown", Content: "first"}
	if _, err := a.WriteCanvas(ctx, o, s.ID, actor, edit); err != nil {
		t.Fatal(err)
	}
	changed("canvas creation")
	if _, err := b.WriteCanvas(ctx, o, s.ID, actor, edit); err != nil || read(s.ID, true) != epoch {
		t.Fatal("duplicate canvas write", err)
	}
	edit = canvas.Edit{OperationID: newID(), CanvasID: edit.CanvasID, Action: "update", BaseRevision: 1, Content: "second"}
	if _, err := b.WriteCanvas(ctx, o, s.ID, actor, edit); err != nil {
		t.Fatal(err)
	}
	changed("canvas revision")
	if _, err := a.RewindSession(ctx, o, s.ID, 1); err != nil {
		t.Fatal(err)
	}
	changed("rewind")
	op, err := a.BeginTimeline(ctx, o, rewind.Request{OperationID: newID(), SessionID: s.ID, Kind: rewind.Rewind, Mode: rewind.ConversationOnly, TargetSeqNo: 0})
	if err != nil {
		t.Fatal(err)
	}
	read(sibling.ID, false)
	if _, err = b.AdvanceTimeline(ctx, o, s.ID, op.OperationID, rewind.Pending, rewind.Completed, ""); err != nil {
		t.Fatal(err)
	}
	changed("timeline resolution")
	// A disconnected desktop can lose its closing callback. Only a hard
	// deadline can release that marker without a terminal receipt.
	const desktop = "bounded-desktop"
	if err := a.BeginBoundedMutation(ctx, o, s.ID, desktop, time.Now().Add(-time.Minute)); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("accepted an already expired desktop", err)
	}
	if err := a.BeginBoundedMutation(ctx, o, s.ID, desktop, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	read(sibling.ID, false)
	expireTestDesktop(t, a, o, s.ID, desktop)
	changed("abandoned desktop")
	if err := b.BeginJobMutation(ctx, o, s.ID, key); err != nil {
		t.Fatal(err)
	}
	if err := a.BeginBoundedMutation(ctx, o, s.ID, key, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	expireTestDesktop(t, a, o, s.ID, key)
	read(sibling.ID, false)
	if err := a.FinishJobMutation(ctx, o, s.ID, key); err != nil {
		t.Fatal(err)
	}
	changed("unbounded job completion")
}

func expireTestDesktop(t *testing.T, db generationRepo, owner api.Scope, sid, key string) {
	t.Helper()
	digest, err := jobMutationHash(sid, key)
	if err != nil {
		t.Fatal(err)
	}
	switch v := db.(type) {
	case *Memory:
		v.mu.Lock()
		defer v.mu.Unlock()
		if w := v.mutations[owner].writers; !w[digest].IsZero() {
			w[digest] = time.Unix(1, 0)
		}
	case *Postgres:
		_, err = v.db.ExecContext(t.Context(), "UPDATE speculative_mutations SET expires_at_us=1 WHERE session_id=$1 AND operation_hash=$2 AND expires_at_us IS NOT NULL", sid, digest[:])
	default:
		t.Fatal("unknown backend")
	}
	if err != nil {
		t.Fatal(err)
	}
}
