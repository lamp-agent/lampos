package store

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/harness"
	"github.com/redis/go-redis/v9"
)

func TestMemoryForkRewindPhysicalHistoryAndSummaries(t *testing.T) {
	ctx := t.Context()
	m := NewMemory()
	owner := api.Scope{TenantID: "lineage", UserID: newID()}
	_, a, err := m.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	appendText := func(s harness.Session, head uint64, label string) harness.SessionEvent {
		t.Helper()
		event, e := m.AppendEvent(ctx, harness.SessionEvent{ID: newID(), Owner: owner, DotID: s.DotID, SessionID: s.ID, Role: api.User, Modality: api.Text, Text: label}, head)
		if e != nil {
			t.Fatal(e)
		}
		return event
	}
	for i := 0; i < 10; i++ {
		if i == 3 {
			_, err = m.AppendEvent(ctx, harness.SessionEvent{ID: newID(), Owner: owner, DotID: a.DotID, SessionID: a.ID, Role: api.System, Modality: api.Summary, Text: "summary", CoveredThrough: 2}, 3)
			if err != nil {
				t.Fatal(err)
			}
			continue
		}
		appendText(a, uint64(i), fmt.Sprintf("a%d", i+1))
	}
	b, err := m.ForkSession(ctx, owner, a.ID, newID(), 6)
	if err != nil {
		t.Fatal(err)
	}
	for i := 6; i < 9; i++ {
		appendText(b, uint64(i), fmt.Sprintf("b%d", i+1))
	}
	c, err := m.ForkSession(ctx, owner, b.ID, newID(), 8)
	if err != nil {
		t.Fatal(err)
	}
	appendText(c, 8, "c9")
	if len(m.sessions[a.ID].events) != 10 || len(m.sessions[b.ID].events) != 3 || len(m.sessions[c.ID].events) != 1 {
		t.Fatal("fork duplicated physical rows")
	}
	for _, id := range []string{a.ID, b.ID} {
		if _, err = m.RewindSession(ctx, owner, id, 1); err != nil {
			t.Fatal(err)
		}
	}
	appendText(a, 10, "different future")
	snapshot, err := m.WorkbenchHistoryPage(ctx, owner, c.ID, 0, 20)
	page := snapshot.Events
	if err != nil || len(page) != 9 || snapshot.StreamHead != 0 || snapshot.LineageRevision != c.LineageRevision {
		t.Fatal("invalid branch replay", len(page), snapshot.StreamHead, snapshot.LineageRevision, err)
	}
	for i, event := range page {
		if event.SessionID != c.ID || event.Seq != uint64(i+1) || i < 6 && event.SourceSessionID != a.ID || i >= 6 && i < 8 && event.SourceSessionID != b.ID || i == 8 && event.SourceSessionID != "" {
			t.Fatal("bad provenance", i, event)
		}
	}
	if _, err = m.RewindSession(ctx, owner, b.ID, 9); err != nil {
		t.Fatal("redo", err)
	}
	w, err := m.Recall(ctx, owner, c.ID)
	if err != nil || w.Summary == nil || w.Summary.SourceSessionID != a.ID || w.Summary.SessionID != c.ID || w.Events[0].Seq != 3 {
		t.Fatal("incorrect inherited summary", w, err)
	}
	if _, err = m.RewindSession(ctx, owner, c.ID, 3); err != nil {
		t.Fatal(err)
	}
	w, err = m.Recall(ctx, owner, c.ID)
	if err != nil || w.Summary != nil || w.Head != 9 || len(w.Events) != 3 {
		t.Fatal("rewind projected a future summary", w, err)
	}
	appendText(c, 9, "c10")
	rows, err := m.History(ctx, owner, c.ID, 2, 2)
	if err != nil || len(rows) != 2 || rows[0].Seq != 3 || rows[1].Seq != 10 {
		t.Fatal("inactive suffix leaked", rows, err)
	}
	if _, err = m.RewindSession(ctx, owner, c.ID, 6); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("revived discarded future", err)
	}
	if _, err = m.ForkSession(ctx, api.Scope{TenantID: "foreign", UserID: owner.UserID}, a.ID, newID(), 1); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

func TestValkeyRewindSameHeadLateFill(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("set LAMP_TEST_VALKEY_ADDR")
	}
	ctx := t.Context()
	m := NewMemory()
	o := api.Scope{TenantID: "lineage-cache", UserID: newID()}
	_, s, err := m.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	cache := NewRedisCache(client)
	hot, err := NewCached(m, cache, CacheOptions{TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		_, err = hot.AppendEvent(ctx, harness.SessionEvent{ID: newID(), Owner: o, DotID: s.DotID, SessionID: s.ID, Role: api.User, Modality: api.Text, Text: fmt.Sprint(i)}, uint64(i))
		if err != nil {
			t.Fatal(err)
		}
	}
	old, err := hot.Recall(ctx, o, s.ID)
	if err != nil || len(old.Events) != 3 {
		t.Fatal(old, err)
	}
	short, err := m.RewindSession(ctx, o, s.ID, 1)
	if err != nil {
		t.Fatal(err)
	}
	// A cache fill that began before the rewind arrives after the new projection.
	w, err := hot.Recall(ctx, o, s.ID)
	if err != nil || len(w.Events) != 1 || w.Head != 3 {
		t.Fatal(w, err)
	}
	if err = cache.Store(ctx, windowKey(s), old, time.Minute); err != nil {
		t.Fatal(err)
	}
	got, err := hot.Recall(ctx, o, s.ID)
	if err != nil || got.LineageRevision != short.LineageRevision || len(got.Events) != 1 {
		t.Fatal("stale fill replaced active branch", got, err)
	}
	// A different runtime, without this process's in-memory singleflight, must see the same view.
	replica, err := NewCached(m, NewRedisCache(client), CacheOptions{TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	_, err = hot.AppendEvent(ctx, harness.SessionEvent{ID: newID(), Owner: o, DotID: s.DotID, SessionID: s.ID, Role: api.User, Modality: api.Text, Text: "new"}, 3)
	if err != nil {
		t.Fatal(err)
	}
	got, err = replica.Recall(ctx, o, s.ID)
	var seqs []uint64
	for _, e := range got.Events {
		seqs = append(seqs, e.Seq)
	}
	if err != nil || !slices.Equal(seqs, []uint64{1, 4}) {
		t.Fatal("replica projection", seqs, err)
	}
}

func TestLineageFencesInFlightWrites(t *testing.T) {
	ctx := t.Context()
	m := NewMemory()
	owner := api.Scope{TenantID: "lineage", UserID: newID()}
	_, s, err := m.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	event := harness.SessionEvent{ID: newID(), SessionID: s.ID, DotID: s.DotID, Owner: owner, Role: api.User, Modality: api.Text, Text: "one"}
	if _, err = m.AppendEvent(ctx, event, 0); err != nil {
		t.Fatal(err)
	}
	event.ID, event.Text = newID(), "two"
	if _, err = m.AppendEvent(ctx, event, 1); err != nil {
		t.Fatal(err)
	}
	if _, err = m.RewindSession(ctx, owner, s.ID, 1); err != nil {
		t.Fatal(err)
	}
	if _, err = m.AppendEvent(ctx, event, 2); !errors.Is(err, api.ErrConflict) {
		t.Fatal("acknowledged abandoned event", err)
	}
	stale := harness.SessionEvent{ID: newID(), SessionID: s.ID, DotID: s.DotID, Owner: owner, Role: api.System, Modality: api.Summary, CoveredThrough: 1, Text: "stale", ExpectedLineageRevision: &s.LineageRevision}
	if _, err = m.AppendEvent(ctx, stale, 2); !errors.Is(err, api.ErrConflict) {
		t.Fatal("accepted stale summary after an equal-head rewind", err)
	}
	other, err := m.ForkSession(ctx, owner, s.ID, newID(), 1)
	if err != nil {
		t.Fatal(err)
	}
	child := newID()
	op := rewind.Operation{Request: rewind.Request{OperationID: newID(), SessionID: s.ID, ChildSessionID: child}, Stage: rewind.Pending}
	m.timelineOps = map[string]rewind.Operation{s.ID + "/" + op.OperationID: op}
	event.ID = newID()
	if _, err = m.AppendEvent(ctx, event, 2); !errors.Is(err, api.ErrConflict) {
		t.Fatal("pending operation permitted write", err)
	}
	if _, err = m.ForkSession(ctx, owner, s.ID, child, 1); !errors.Is(err, api.ErrConflict) {
		t.Fatal("pending operation permitted fork", err)
	}
	worker := rewind.WithOperation(ctx, op.OperationID)
	if _, err = m.ForkSession(worker, owner, other.ID, child, 1); !errors.Is(err, api.ErrConflict) {
		t.Fatal("different source claimed a reserved child using a colliding operation ID", err)
	}
	forked, err := m.ForkSession(worker, owner, s.ID, child, 1)
	if err != nil {
		t.Fatal(err)
	}
	if again, retry := m.ForkSession(worker, owner, s.ID, child, 1); retry != nil || again.ID != forked.ID {
		t.Fatal("fork retry", again, retry)
	}
}
