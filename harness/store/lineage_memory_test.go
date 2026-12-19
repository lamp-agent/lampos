package store

import (
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/redis/go-redis/v9"
)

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
