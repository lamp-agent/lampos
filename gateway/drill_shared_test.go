package gateway

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/redis/go-redis/v9"
)

func TestPublicDrillAcrossReplicas(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("set LAMP_TEST_VALKEY_ADDR for shared drill sessions")
	}
	cache := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { cache.Close() })
	owner := api.Scope{TenantID: fmt.Sprintf("drill_cluster_%d", time.Now().UnixNano()), UserID: "drill_alice"}
	key := ownerkeys.CachePrefix(owner) + "public-drill:v1"
	fence := ownerkeys.ErasureFence(owner)
	t.Cleanup(func() {
		ctx, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		cache.Del(ctx, key, key+":writer", key+":active", fence)
	})
	a, b := newDrillIngressFixture(t, 0), newDrillIngressFixture(t, 0)
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	issuer, public, err := identity.NewChaosSigner("shared-drill", private)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []*drillIngressFixture{&a, &b} {
		router, err := newDrillRouter(ResilienceConfig{ChaosEnabled: true}, func(string) string { return string(public) }, a.live)
		if err != nil {
			t.Fatal(err)
		}
		router.cache = cache
		t.Cleanup(router.close)
		f.service.drills, f.service.access, f.issuer, f.live = router, a.service.access, issuer, a.live
	}
	_, ah := a.credentials(t, owner)
	bh := ah
	checked := func(f drillIngressFixture, h http.Header, method, path, body string, code int) string {
		t.Helper()
		n, data, err := f.call(method, path, body, h)
		if err != nil || n != code {
			t.Fatalf("%s %s = %d %s, %v", method, path, n, data, err)
		}
		return data
	}
	type boot struct {
		Primary sessionInfo `json:"primary_session"`
	}
	bootstrap := func(f drillIngressFixture, h http.Header) string {
		t.Helper()
		var x boot
		data := checked(f, h, "POST", "/v1/me/bootstrap", "{}", 200)
		if json.Unmarshal([]byte(data), &x) != nil || x.Primary.ID == "" {
			t.Fatalf("no primary in %s", data)
		}
		return x.Primary.ID
	}
	id := bootstrap(a, ah)
	if p := bootstrap(b, bh); p != id {
		t.Fatalf("other replica returned primary %s, want %s", p, id)
	}
	ttl, err := cache.PTTL(t.Context(), key).Result()
	if err != nil || ttl > 15*time.Minute || ttl < 14*time.Minute {
		t.Fatalf("retention %v %v", ttl, err)
	}
	path := "/v1/sessions/" + id
	turn := func(f drillIngressFixture, h http.Header, msg string) {
		t.Helper()
		got := checked(f, h, "POST", path+"/turns", fmt.Sprintf(`{"text":%q}`, msg), 200)
		if !strings.Contains(got, id) || !strings.Contains(got, msg) {
			t.Fatalf("turn %s", got)
		}
	}
	turn(a, ah, "from the first replica")
	turn(b, bh, "continued on the second replica")
	history := checked(a, ah, "GET", path+"/history", "", 200)
	if !strings.Contains(history, "from the first replica") || !strings.Contains(history, "continued on the second replica") {
		t.Fatalf("history lost a turn: %s", history)
	}
	// Two independent writers must preserve both commits, sharing the same
	// canonical sequence and the same original expiry.
	var group sync.WaitGroup
	for i, p := range []struct {
		f drillIngressFixture
		h http.Header
	}{{a, ah}, {b, bh}} {
		group.Add(1)
		go func() {
			defer group.Done()
			n, data, err := p.f.call("POST", path+"/turns", fmt.Sprintf(`{"text":"concurrent %d"}`, i), p.h)
			if err != nil || n != 200 {
				t.Errorf("concurrent turn %d: %d %s %v", i, n, data, err)
			}
		}()
	}
	group.Wait()
	var events []eventInfo
	history = checked(b, bh, "GET", path+"/history", "", 200)
	if err := json.Unmarshal([]byte(history), &events); err != nil || len(events) != 8 {
		t.Fatalf("history %s: %v", history, err)
	}
	for i, e := range events {
		if e.Seq != uint64(i+1) {
			t.Fatalf("event %d has sequence %d", i, e.Seq)
		}
	}

	neutral := agentAPIPrefix + "/sessions/" + id
	msg := `{"text":"async cluster turn","idempotency_key":"cluster-turn"}`
	first := checked(a, ah, "POST", neutral+"/messages", msg, 202)
	var rec struct {
		Run string `json:"run_id"`
	}
	if json.Unmarshal([]byte(first), &rec) != nil || rec.Run == "" {
		t.Fatal(first)
	}
	by := time.Now().Add(4 * time.Second)
	for {
		view := checked(b, bh, "GET", agentAPIPrefix+"/runs/"+rec.Run, "", 200)
		if strings.Contains(view, "COMPLETED") {
			break
		}
		if !time.Now().Before(by) {
			t.Fatalf("run did not finish: %s", view)
		}
		time.Sleep(20 * time.Millisecond)
	}
	duplicate := checked(b, bh, "POST", neutral+"/messages", msg, 202)
	if !strings.Contains(duplicate, rec.Run) {
		t.Fatalf("idempotent retry: %s", duplicate)
	}
	if !strings.Contains(checked(b, bh, "GET", neutral+"/events", "", 200), "async cluster turn") {
		t.Fatal("missing asynchronous result")
	}
	_, other := b.credentials(t, api.Scope{TenantID: owner.TenantID, UserID: "drill_bob"})
	checked(b, other, "GET", path+"/history", "", 403)
	_, live := b.credentials(t, api.Scope{TenantID: "consumer", UserID: "alice"})
	checked(b, live, "GET", path+"/history", "", 404)
	if ttl2 := cache.PTTL(t.Context(), key).Val(); ttl2 <= 0 || ttl2 >= ttl {
		t.Fatalf("expiry was extended: %v -> %v", ttl, ttl2)
	}

	// An existing local or remote kernel cannot authorize through erasure.
	if err := cache.Set(t.Context(), fence, "1", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	checked(b, bh, "GET", path+"/history", "", 403)
	checked(a, ah, "POST", "/v1/me/bootstrap", "{}", 403)
	cache.Del(t.Context(), fence)
	if !cache.PExpire(t.Context(), key, time.Millisecond).Val() {
		t.Fatal("checkpoint absent")
	}
	time.Sleep(15 * time.Millisecond)
	checked(a, ah, "GET", path+"/history", "", 403)
	if fresh := bootstrap(b, bh); fresh == id {
		t.Fatal("retired primary resurrected")
	}
}

func TestSharedDrillCrashBeforeFirstWorkerOutput(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("set LAMP_TEST_VALKEY_ADDR for drill writer takeover")
	}
	cache := redis.NewClient(&redis.Options{Addr: addr})
	defer cache.Close()
	owner := api.Scope{TenantID: fmt.Sprintf("drill_takeover_%d", time.Now().UnixNano()), UserID: "drill_alice"}
	c, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := traffic.WithContext(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	key := ownerkeys.CachePrefix(owner) + "public-drill:v1"
	keys := []string{ownerkeys.ErasureFence(owner), key, key + ":writer", key + ":active"}
	defer cache.Del(ctx, keys...)
	first := &sharedDrill{cache: cache, scope: c, keys: keys, request: newUUID()}
	values, err := admitSharedDrill.Run(ctx, cache, keys, first.request, 60000, 60000, true).StringSlice()
	if err != nil || len(values) != 2 {
		t.Fatal(values, err)
	}
	first.generation = values[0]
	m, writer, err := first.checkout(ctx, true)
	if err != nil || !writer {
		t.Fatal(writer, err)
	}
	w := &drillWriter{Memory: m, session: first}
	_, session, err := w.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	run, err := w.CreateRun(ctx, store.Run{Owner: owner, SessionID: session.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	a, err := w.ClaimRun(ctx, "original", 25*time.Millisecond)
	if err != nil || a == nil || a.ID != run.ID {
		t.Fatal(a, err)
	}
	// No worker journal append or graceful release takes place before the crash.
	if err := cache.PExpire(ctx, keys[2], time.Millisecond).Err(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(40 * time.Millisecond)
	second := *first
	second.request = newUUID()
	recovered, writer, err := second.checkout(ctx, true)
	if err != nil || !writer {
		t.Fatal(writer, err)
	}
	next := &drillWriter{Memory: recovered, session: &second}
	b, err := next.ClaimRun(ctx, "replacement", time.Second)
	if err != nil || b == nil || b.ID != run.ID || b.LeaseEpoch <= a.LeaseEpoch || b.CrashTakeoverCount != 1 {
		t.Fatal(b, err)
	}
	if _, err = w.save(ctx); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("stale writer replaced claimed run: %v", err)
	}
	if err = cache.Set(ctx, keys[0], "1", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if err = next.CheckRunLease(ctx, *b); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("erased worker lease: %v", err)
	}
}
