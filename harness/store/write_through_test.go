package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/fault"
)

type failedCache struct {
	writes int
}

func (*failedCache) Load(context.Context, string, uint64, time.Duration) (harness.Window, bool, error) {
	return harness.Window{}, false, fault.New(fault.TransientUpstream, errors.New("Redis unavailable"))
}

func (f *failedCache) Store(context.Context, string, harness.Window, time.Duration) error {
	f.writes++
	return errors.New("Redis unavailable")
}

func TestWriteThroughAndDurableFailureBoundary(t *testing.T) {
	ctx := context.Background()
	mem := store.NewMemory()
	s := session(t, mem)
	cold := &cold{Repository: mem}
	cache := newCache()
	r, err := store.NewCached(cold, cache, store.CacheOptions{TTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	appendMsg(t, r, s, "one", "first", api.User, 0)
	e := harness.SessionEvent{ID: "two", Owner: s.Owner, DotID: s.DotID, SessionID: s.ID, Role: api.Assistant, Modality: api.Text, Text: "second"}
	if err := r.Append(ctx, e, 1); err != nil {
		t.Fatal(err)
	}
	if cache.stores != 2 || cold.calls.Load() != 0 {
		t.Fatal("append did not populate cache directly", cache.stores, cold.calls.Load())
	}
	w, err := r.Recall(ctx, s.Owner, s.ID)
	if err != nil || w.Head != 2 || cold.calls.Load() != 0 {
		t.Fatal(w, err)
	}
	e.ID = "rejected"
	if err := r.Append(ctx, e, 0); !errors.Is(err, api.ErrConflict) || cache.stores != 2 {
		t.Fatal(err, cache.stores)
	}

	failure := &failedCache{}
	fallback, err := store.NewCached(mem, failure, store.CacheOptions{})
	if err != nil {
		t.Fatal(err)
	}
	second := api.Scope{TenantID: "tenant", UserID: "other"}
	_, s2, err := fallback.EnsureDot(ctx, second)
	if err != nil {
		t.Fatal(err)
	}
	one := appendMsg(t, fallback, s2, "offline", "survives", api.User, 0)
	if failure.writes != 1 || one.Seq != 1 {
		t.Fatal(failure.writes, one)
	}
	replay, err := fallback.AppendEvent(ctx, one, 0)
	if err != nil || replay.Seq != 1 {
		t.Fatal(replay, err)
	}
	w, err = fallback.Recall(ctx, second, s2.ID)
	if err != nil || w.Head != 1 || len(w.Events) != 1 || w.Events[0].Text != "survives" {
		t.Fatal(w, err)
	}
}
