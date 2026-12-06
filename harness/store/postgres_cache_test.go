package store_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/redis/go-redis/v9"
)

type observedRedisCache struct {
	*store.RedisCache
	key string
}

func (c *observedRedisCache) AppendRaw(ctx context.Context, key string, e harness.SessionEvent, ttl time.Duration) (bool, error) {
	c.key = key
	return c.RedisCache.AppendRaw(ctx, key, e, ttl)
}

// Supply an isolated database initialized with all numbered migrations. This test never drops
// a database or clears a cache. Every run allocates its own authenticated identity.

func TestPostgresValkeyRoundTrip(t *testing.T) {
	const dsnEnv, addrEnv = "LAMP_TEST_POSTGRES_DSN", "LAMP_TEST_VALKEY_ADDR"
	dsn := os.Getenv(dsnEnv)
	addr := os.Getenv(addrEnv)
	if dsn == "" || addr == "" {
		t.Skipf("set %s and %s to run against test services", dsnEnv, addrEnv)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	source := &cold{Repository: store.NewPostgres(db)}
	cache := &observedRedisCache{RedisCache: store.NewRedisCache(client)}
	repo, err := store.NewCached(source, cache, store.CacheOptions{TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	o := api.Scope{TenantID: "lamp-integration", UserID: fmt.Sprintf("test-%d", time.Now().UnixNano())}
	_, s, err := repo.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	var ids [4]string
	for i := range ids {
		if err := db.QueryRowContext(ctx, "SELECT gen_random_uuid()").Scan(&ids[i]); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		_, err = repo.AppendEvent(ctx, harness.SessionEvent{ID: ids[i], Owner: o, DotID: s.DotID, SessionID: s.ID, Role: api.User, Modality: api.Text, Text: "turn"}, uint64(i))
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err = repo.AppendEvent(ctx, harness.SessionEvent{ID: ids[2], Owner: o, DotID: s.DotID, SessionID: s.ID, Role: api.System, Modality: api.Summary, Text: "early turn", CoveredThrough: 1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	_, err = repo.AppendEvent(ctx, harness.SessionEvent{ID: ids[3], Owner: o, DotID: s.DotID, SessionID: s.ID, Role: api.Assistant, Modality: api.Text, Text: "after summary", InputTokens: 17, OutputTokens: 5, CachedPromptTokens: 11}, 3)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if i == 2 {
			ttl, err := client.PTTL(ctx, cache.key).Result()
			if err != nil || ttl <= 0 || ttl > time.Minute {
				t.Fatalf("missing/bad hot TTL: %v %v", ttl, err)
			}
			if ok, err := client.PExpireAt(ctx, cache.key, time.Unix(1, 0)).Result(); err != nil || !ok {
				t.Fatalf("failed to expire test window: %v %v", ok, err)
			}
		}
		w, err := repo.Recall(ctx, o, s.ID)
		if err != nil || w.Head != 4 || w.Summary == nil || w.Summary.Seq != 3 || w.Summary.CoveredThrough != 1 ||
			len(w.Events) != 2 || w.Events[0].ID != ids[1] || w.Events[1].ID != ids[3] || w.Events[1].CachedPromptTokens != 11 {
			t.Fatal(w, err)
		}
		want := int32(0) // The durable appends have already populated Redis.
		if i == 2 {
			want = 1
		}
		if source.calls.Load() != want {
			t.Fatalf("step %d made %d SQL history reads, want %d", i, source.calls.Load(), want)
		}
	}
	exerciseTasks(t, repo, o)
	exerciseFacts(t, repo, o)
}
