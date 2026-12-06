package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

func TestPostgresTimelineHistoryAndCompaction(t *testing.T) {
	db := postgresTestPool(t)
	exerciseTimelineHistory(t, NewPostgres(db), db, "SELECT COUNT(*) FROM session_events WHERE session_id=$1")
}

type forkHistoryRepository interface {
	Repository
	ForkSession(context.Context, api.Scope, string, string, uint64) (harness.Session, error)
	RewindSession(context.Context, api.Scope, string, uint64) (harness.Session, error)
	AppendEvent(context.Context, harness.SessionEvent, uint64) (harness.SessionEvent, error)
}

func exerciseTimelineHistory(t *testing.T, repo forkHistoryRepository, db *sql.DB, count string) {
	t.Helper()
	ctx := t.Context()
	owner := api.Scope{TenantID: "timeline-" + newID(), UserID: "same"}
	dot, a, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	write := func(s *harness.Session, text string, coverage uint64) harness.SessionEvent {
		t.Helper()
		e := harness.SessionEvent{ID: newID(), SessionID: s.ID, Owner: owner, DotID: dot.ID, Modality: api.Text, Role: api.User, Text: text}
		if coverage > 0 {
			e.Modality = api.Summary
			e.Role = api.System
			e.CoveredThrough = coverage
		}
		saved, err := repo.AppendEvent(ctx, e, s.LastSeq)
		if err != nil {
			t.Fatal(err)
		}
		*s, err = repo.Get(ctx, owner, s.ID)
		if err != nil {
			t.Fatal(err)
		}
		return saved
	}
	fork := func(s harness.Session, point uint64) harness.Session {
		t.Helper()
		child, err := repo.ForkSession(ctx, owner, s.ID, newID(), point)
		if err != nil {
			t.Fatal(err)
		}
		return child
	}
	rewind := func(s *harness.Session, point uint64) {
		t.Helper()
		*s, err = repo.RewindSession(ctx, owner, s.ID, point)
		if err != nil {
			t.Fatal(err)
		}
	}
	verify := func(s harness.Session, want []string) {
		t.Helper()
		events, err := repo.History(ctx, owner, s.ID, 0, 100)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]string, len(events))
		for i, e := range events {
			got[i] = e.Text
			if e.SessionID != s.ID {
				t.Fatal("physical origin replaced authorized view")
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("history %+v want %+v", got, want)
		}
	}
	write(&a, "A1", 0)
	write(&a, "A2", 0)
	a3 := write(&a, "summary", 2)
	a4 := write(&a, "A4", 0)
	write(&a, "A5", 0)
	b := fork(a, 4)
	write(&b, "B5", 0)
	write(&b, "B6", 0)
	c := fork(b, 5)
	c6 := write(&c, "C6", 0)
	verify(c, []string{"A1", "A2", "summary", "A4", "B5", "C6"})
	w, err := repo.Recall(ctx, owner, c.ID)
	if err != nil || w.Summary == nil || w.Summary.ID != a3.ID || w.Summary.SourceSessionID != a.ID || len(w.Events) != 3 || w.Events[0].ID != a4.ID || w.Events[0].SourceSessionID != a.ID || w.Events[1].SourceSessionID != b.ID || w.Events[2].ID != c6.ID || w.Events[2].SourceSessionID != "" {
		t.Fatalf("inherited summary, tail or origin: %+v %v", w, err)
	}
	rewind(&a, 1)
	w, err = repo.Recall(ctx, owner, a.ID)
	if err != nil || w.Head != 5 || w.LineageRevision != a.LineageRevision || len(w.Events) != 1 || w.Summary != nil {
		t.Fatalf("rewound window: %+v %v", w, err)
	}
	rewind(&a, 5)
	verify(a, []string{"A1", "A2", "summary", "A4", "A5"})
	rewind(&a, 2)
	write(&a, "A6", 0)
	if _, err = repo.RewindSession(ctx, owner, a.ID, 4); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("hidden suffix restored after divergence: %v", err)
	}
	if _, err = repo.AppendEvent(ctx, a4, a.LastSeq); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("hidden canonical event was replayed into active context: %v", err)
	}
	verify(a, []string{"A1", "A2", "A6"})
	verify(b, []string{"A1", "A2", "summary", "A4", "B5", "B6"})
	rewind(&b, 2)
	write(&b, "B7", 0)
	verify(b, []string{"A1", "A2", "B7"})
	verify(c, []string{"A1", "A2", "summary", "A4", "B5", "C6"})
	hiddenSummary := write(&b, "B8 summary", 7)
	w, err = repo.Recall(ctx, owner, b.ID)
	if err != nil || w.Summary == nil || w.Summary.ID != hiddenSummary.ID || len(w.Events) != 0 {
		t.Fatalf("compaction after divergence: %+v %v", w, err)
	}
	var n int
	if err = db.QueryRowContext(ctx, count, c.ID).Scan(&n); err != nil || n != 1 {
		t.Fatalf("fork copied physical events: %d %v", n, err)
	}
	foreign := api.Scope{TenantID: owner.TenantID + "-other", UserID: owner.UserID}
	if _, err = repo.Recall(ctx, foreign, c.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-tenant inherited recall: %v", err)
	}
	first := fork(a, 0)
	for i := 1; i <= 10; i++ {
		write(&first, fmt.Sprintf("A:%d", i), 0)
	}
	second := fork(first, 6)
	for i := 7; i <= 10; i++ {
		write(&second, fmt.Sprintf("B:%d", i), 0)
	}
	third := fork(second, 8)
	if first.ForkProfileKind != harness.Primary || second.ForkProfileKind != harness.Primary || third.ForkProfileKind != harness.Primary {
		t.Fatal("descendants did not retain the original primary deployment profile")
	}
	if strings.Contains(count, "$1") {
		var cursor uint64
		if err = db.QueryRowContext(ctx, "SELECT last_weaved_seq_no FROM sessions WHERE id=$1", third.ID).Scan(&cursor); err != nil || cursor != 8 {
			t.Fatal("fork weaving cursor", cursor, err)
		}
	}
	write(&third, "C:9", 0)
	write(&third, "C:10", 0)
	verify(third, []string{"A:1", "A:2", "A:3", "A:4", "A:5", "A:6", "B:7", "B:8", "C:9", "C:10"})
	for _, pair := range []struct {
		id string
		n  int
	}{{first.ID, 10}, {second.ID, 4}, {third.ID, 2}} {
		if err = db.QueryRowContext(ctx, count, pair.id).Scan(&n); err != nil || n != pair.n {
			t.Fatalf("physical event row count %d, want %d: %v", n, pair.n, err)
		}
	}
}
