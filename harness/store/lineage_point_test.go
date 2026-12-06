package store

import (
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

type timelinePointRepository interface {
	Repository
	LineageStore
	TimelinePointReader
}

func TestRetainedTimelinePoint(t *testing.T) {
	t.Run("memory", func(t *testing.T) { exerciseTimelinePoint(t, NewMemory()) })
	t.Run("postgres", func(t *testing.T) { exerciseTimelinePoint(t, NewPostgres(postgresTestPool(t))) })
}

func exerciseTimelinePoint(t *testing.T, repo timelinePointRepository) {
	t.Helper()
	ctx := t.Context()
	o := api.Scope{TenantID: "timeline-point", UserID: newID()}
	_, s, err := repo.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	appendAt := func(head uint64) {
		t.Helper()
		_, err := repo.AppendEvent(ctx, harness.SessionEvent{ID: newID(), SessionID: s.ID, Owner: o,
			DotID: s.DotID, Modality: api.Text, Role: api.User, Text: "event"}, head)
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := uint64(0); i < 3; i++ {
		appendAt(i)
	}
	child, err := repo.ForkSession(ctx, o, s.ID, newID(), 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.RewindSession(ctx, o, s.ID, 1); err != nil {
		t.Fatal(err)
	}
	check := func(session string, seq uint64, redo bool, expected error) {
		t.Helper()
		if err := repo.CheckTimelinePoint(ctx, o, session, seq, redo); !errors.Is(err, expected) {
			t.Fatalf("session %s point %d redo=%v: got %v want %v", session, seq, redo, err, expected)
		}
	}
	check(s.ID, 0, false, nil)
	check(s.ID, 2, false, api.ErrInvalid)
	check(s.ID, 2, true, nil)
	appendAt(3)
	check(s.ID, 2, true, api.ErrInvalid)
	check(s.ID, 2, false, api.ErrInvalid)
	check(s.ID, 4, false, nil)
	check(child.ID, 2, false, nil)
	if err := repo.CheckTimelinePoint(ctx, api.Scope{TenantID: o.TenantID, UserID: newID()}, child.ID, 0, true); !errors.Is(err, ErrNotFound) {
		t.Fatal("foreign owner checked another session's point", err)
	}
}
