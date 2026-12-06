package store_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type summarizer struct {
	seen []providers.ChatRequest
}

func (s *summarizer) Complete(_ context.Context, r providers.ChatRequest) (providers.ChatResult, error) {
	s.seen = append(s.seen, r)
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: "Remembered the red bicycle."}}}, FinishReason: "stop"}, nil
}

func (s *summarizer) Stream(context.Context, providers.ChatRequest, func(providers.ChatDelta) error) error {
	panic("unexpected streaming compactor")
}

type cachedEntry struct {
	w       harness.Window
	expires time.Time
}

type fakeCache struct {
	mu      sync.Mutex
	entries map[string]cachedEntry
	now     time.Time
	stores  int
}

func newCache() *fakeCache {
	return &fakeCache{entries: map[string]cachedEntry{}, now: time.Unix(0, 0)}
}

func (f *fakeCache) Store(_ context.Context, key string, w harness.Window, ttl time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if ttl <= 0 {
		panic("unbounded hot cache")
	}
	old := f.entries[key]
	if old.w.Head > w.Head && old.expires.After(f.now) {
		return nil
	}
	f.entries[key] = cachedEntry{w, f.now.Add(ttl)}
	f.stores++
	return nil
}

func (f *fakeCache) Load(_ context.Context, key string, head uint64, refresh time.Duration) (harness.Window, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.entries[key]
	if !ok || v.w.Head != head || !v.expires.After(f.now) {
		return harness.Window{}, false, nil
	}
	if refresh > 0 {
		v.expires = f.now.Add(refresh)
		f.entries[key] = v
	}
	return v.w, true, nil
}

func (f *fakeCache) advance(d time.Duration) {
	f.mu.Lock()
	f.now = f.now.Add(d)
	f.mu.Unlock()
}

type cold struct {
	store.Repository
	calls            atomic.Int32
	entered, release chan struct{}
}

func (c *cold) Recall(ctx context.Context, o api.Scope, id string) (harness.Window, error) {
	n := c.calls.Add(1)
	if c.entered != nil && n == 1 {
		close(c.entered)
		select {
		case <-ctx.Done():
			return harness.Window{}, ctx.Err()
		case <-c.release:
		}
	}
	return c.Repository.Recall(ctx, o, id)
}

func session(t *testing.T, r store.Repository) harness.Session {
	t.Helper()
	_, s, e := r.EnsureDot(context.Background(), api.Scope{TenantID: "school", UserID: "alex"})
	if e != nil {
		t.Fatal(e)
	}
	return s
}

func appendMsg(t *testing.T, r store.Repository, s harness.Session, id, text string, role api.Role, head uint64) harness.SessionEvent {
	t.Helper()
	e, err := r.AppendEvent(context.Background(), harness.SessionEvent{ID: id, Owner: s.Owner, DotID: s.DotID, SessionID: s.ID, Role: role, Modality: api.Text, Text: text}, head)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestAppendIsolationIdempotencyAndPagination(t *testing.T) {
	ctx := context.Background()
	r := store.NewMemory()
	s := session(t, r)
	d, again, err := r.EnsureDot(ctx, s.Owner)
	if err != nil || again.ID != s.ID || d.ID != s.DotID {
		t.Fatal(again, err)
	}
	original := appendMsg(t, r, s, "e1", "red", api.User, 0)
	appendMsg(t, r, s, "e2", "ack", api.Assistant, 1)
	replay, err := r.AppendEvent(ctx, original, 0)
	if err != nil || replay.Seq != 1 {
		t.Fatal(replay, err)
	}
	original.Text = "blue"
	if _, err := r.AppendEvent(ctx, original, 0); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	if _, err := r.History(ctx, api.Scope{TenantID: "other", UserID: s.Owner.UserID}, s.ID, 0, 20); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
	got, err := r.History(ctx, s.Owner, s.ID, 1, 1)
	if err != nil || len(got) != 1 || got[0].ID != "e2" {
		t.Fatal(got, err)
	}
	if err := r.ArchiveTask(ctx, s.Owner, s.ID); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	var group sync.WaitGroup
	var winners atomic.Int32
	for _, id := range []string{"a", "b"} {
		group.Add(1)
		go func(id string) {
			defer group.Done()
			e := original
			e.ID = id
			_, err := r.AppendEvent(ctx, e, 2)
			if err == nil {
				winners.Add(1)
			} else if !errors.Is(err, api.ErrConflict) {
				t.Error(err)
			}
		}(id)
	}
	group.Wait()
	if winners.Load() != 1 {
		t.Fatalf("concurrent head accepted %d writers", winners.Load())
	}
}

func TestEventRetryRequiresOneCompleteJSONValue(t *testing.T) {
	ctx := context.Background()
	repo := store.NewMemory()
	s := session(t, repo)
	event := harness.SessionEvent{ID: "tool-result", Owner: s.Owner, DotID: s.DotID, SessionID: s.ID, Role: api.Tool, Modality: api.ToolUse, Tool: []byte(`{"rows":3}`)}
	if err := repo.Append(ctx, event, 0); err != nil {
		t.Fatal(err)
	}
	event.Tool = []byte(`{"rows":3} {"rows":4}`)
	if err := repo.Append(ctx, event, 0); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("accepted a retry with trailing data: %v", err)
	}
}

func TestCompactionWithRetainedTailAndExpiredCache(t *testing.T) {
	ctx := context.Background()
	r := store.NewMemory()
	s := session(t, r)
	cache := newCache()
	cold := &cold{Repository: r}
	hot, err := store.NewCached(cold, cache, store.CacheOptions{TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	model := &summarizer{}
	var head uint64
	for turn := 1; turn <= 11; turn++ {
		u := appendMsg(t, r, s, string(rune('a'+turn))+"u", "red bicycle", api.User, head)
		a := appendMsg(t, r, s, string(rune('a'+turn))+"a", "ack", api.Assistant, u.Seq)
		head = a.Seq
		if turn == 10 {
			if err := store.Compact(ctx, hot, s, store.DefaultPolicy(), model); err != nil {
				t.Fatal(err)
			}
			if len(model.seen) != 0 {
				t.Fatal("compacted at ten turns")
			}
		}
	}
	if err := store.Compact(ctx, hot, s, store.DefaultPolicy(), model); err != nil {
		t.Fatal(err)
	}
	if len(model.seen) != 1 {
		t.Fatalf("got %d model requests", len(model.seen))
	}
	w, err := hot.Recall(ctx, s.Owner, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if w.Head != 23 || w.Summary == nil || w.Summary.Seq != 23 || w.Summary.CoveredThrough != 2 || len(w.Events) != 20 || w.Events[0].Seq != 3 || w.Events[19].Seq != 22 {
		t.Fatalf("incorrect summary+tail: %+v", w)
	}
	calls := cold.calls.Load()
	if _, err := hot.Recall(ctx, s.Owner, s.ID); err != nil {
		t.Fatal(err)
	}
	if cold.calls.Load() != calls {
		t.Fatal("cache hit went cold")
	}
	cache.advance(time.Minute)
	recovered, err := hot.Recall(ctx, s.Owner, s.ID)
	if err != nil || cold.calls.Load() != calls+1 || recovered.Summary == nil || recovered.Events[0].Seq != 3 || len(recovered.Events) != 20 {
		t.Fatal(recovered, err)
	}
	full, err := r.History(ctx, s.Owner, s.ID, 0, 23)
	if err != nil || len(full) != 23 || full[0].Seq != 1 || full[22].Modality != api.Summary {
		t.Fatal("lost canonical history", err)
	}
}

func TestTokenBudgetCanTriggerBeforeTurnLimit(t *testing.T) {
	ctx := context.Background()
	r := store.NewMemory()
	s := session(t, r)
	appendMsg(t, r, s, "a", "very long red bicycle conversation", api.User, 0)
	appendMsg(t, r, s, "b", "ok", api.Assistant, 1)
	appendMsg(t, r, s, "c", "next turn", api.User, 2)
	p := store.DefaultPolicy()
	p.PrimaryTokens = 12
	model := &summarizer{}
	if err := store.Compact(ctx, r, s, p, model); err != nil {
		t.Fatal(err)
	}
	w, err := r.Recall(ctx, s.Owner, s.ID)
	if err != nil || w.Summary == nil || w.Summary.CoveredThrough != 2 || len(w.Events) != 1 {
		t.Fatal(w, err)
	}
}

func TestSingleflightAndRefresh(t *testing.T) {
	ctx := context.Background()
	mem := store.NewMemory()
	s := session(t, mem)
	appendMsg(t, mem, s, "one", "hello", api.User, 0)
	src := &cold{Repository: mem, entered: make(chan struct{}), release: make(chan struct{})}
	cache := newCache()
	r, err := store.NewCached(src, cache, store.CacheOptions{TTL: time.Minute, RefreshTTLOnHit: true})
	if err != nil {
		t.Fatal(err)
	}
	var g sync.WaitGroup
	for i := 0; i < 24; i++ {
		g.Add(1)
		go func() {
			defer g.Done()
			w, err := r.Recall(ctx, s.Owner, s.ID)
			if err != nil || w.Head != 1 {
				t.Error(w, err)
				return
			}
			w.Events[0].Text = "local mutation"
		}()
	}
	<-src.entered
	close(src.release)
	g.Wait()
	if src.calls.Load() != 1 {
		t.Fatalf("coalesced misses performed %d cold reads", src.calls.Load())
	}
	for i := 0; i < 2; i++ {
		cache.advance(45 * time.Second)
		w, err := r.Recall(ctx, s.Owner, s.ID)
		if err != nil || w.Events[0].Text != "hello" || src.calls.Load() != 1 {
			t.Fatal(w, err)
		}
	}
	appendMsg(t, mem, s, "two", "world", api.Assistant, 1)
	w, err := r.Recall(ctx, s.Owner, s.ID)
	if err != nil || w.Head != 2 || len(w.Events) != 2 {
		t.Fatal("stale cached head", w, err)
	}
}
