package scheduler

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/redis/go-redis/v9"
)

func TestSchedulerStorageRequirements(t *testing.T) {
	ctx := t.Context()
	if _, err := Open(ctx, new(sql.DB), nil, Settings{}, nil); err == nil {
		t.Fatal("standalone scheduler accepted missing Valkey")
	}
	if _, err := OpenEmbedded(ctx, nil, nil, Settings{}, nil); err == nil {
		t.Fatal("embedded scheduler accepted missing PostgreSQL")
	}
}

func TestEmbeddedSchedulerWithoutValkey(t *testing.T) {
	db, _, _ := fixture(t)
	t.Setenv("LAMP_ERASURE_ENABLED", "false")
	h, err := OpenEmbedded(t.Context(), db, nil, Settings{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	woke := false
	h.SetLocalReady(func() { woke = true })
	if err := h.pulse.NotifyReady(t.Context()); err != nil || !woke {
		t.Fatal("embedded runtime missed a ready notification", err)
	}
	t.Setenv("LAMP_ERASURE_ENABLED", "true")
	if _, err := OpenEmbedded(t.Context(), db, nil, Settings{}, nil); err == nil {
		t.Fatal("erasure accepted missing Valkey")
	}
}

func TestLocalReadyConcurrentRegistration(t *testing.T) {
	h := &Host{}
	if err := h.notifyLocalReady(t.Context()); err != nil {
		t.Fatal(err)
	}
	var wakes int
	wake := func() { wakes++ }
	h.SetLocalReady(wake)
	h.SetLocalReady(nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 1000 {
			h.SetLocalReady(wake)
		}
	}()
	for range 1000 {
		if err := h.notifyLocalReady(t.Context()); err != nil {
			t.Error(err)
		}
	}
	<-done
	if wakes != 1000 {
		t.Fatalf("received %d wakeups, want 1000", wakes)
	}
}

func TestReadySettings(t *testing.T) {
	var cfg Settings
	if err := cfg.defaults(); err != nil || cfg.ReadyTransport != "dual" || cfg.ReadyShards != 1 {
		t.Fatalf("default ready transport = %+v, %v", cfg, err)
	}
	for _, cfg := range []Settings{{ReadyTransport: "bad"}, {ReadyShards: -1}, {ReadyShards: 17}} {
		if cfg.defaults() == nil {
			t.Fatalf("accepted %+v", cfg)
		}
	}
}

func readyFixture(t *testing.T, transport string) *ReadyBus {
	t.Helper()
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("set LAMP_TEST_VALKEY_ADDR to exercise ready streams")
	}
	cache := redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true, MaxRetries: -1})
	t.Cleanup(func() { _ = cache.Close() })
	b, err := NewReadyBus(cache, Settings{ReadyTransport: transport, ReadyShards: 2})
	if err != nil {
		t.Fatal(err)
	}
	for i := range b.keys {
		b.keys[i] += ":test:" + rand.Text()
	}
	t.Cleanup(func() {
		if len(b.keys) > 0 {
			ctx, stop := context.WithTimeout(context.Background(), time.Second)
			defer stop()
			_ = cache.Del(ctx, b.keys...).Err()
		}
	})
	return b
}

func TestReadyDualRolloutAndRetention(t *testing.T) {
	b := readyFixture(t, "dual")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	sub := b.cache.Subscribe(ctx, ReadyChannel)
	defer sub.Close()
	if _, err := sub.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	if err := b.publish(ctx); err != nil {
		t.Fatal(err)
	}
	msg, err := sub.ReceiveMessage(ctx)
	if err != nil || msg.Payload != "1" {
		t.Fatal("legacy Runtime missed a Pulse notification", msg, err)
	}
	for range 2 * readyBatch {
		if err := b.append(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range b.keys {
		rows, err := b.cache.XRange(ctx, key, "-", "+").Result()
		if err != nil || len(rows) != readyBatch {
			t.Fatalf("stream size %d, want %d: %v", len(rows), readyBatch, err)
		}
		for _, m := range rows {
			if len(m.Values) != 1 || m.Values["ready"] != "1" {
				t.Fatal("ready channel exposed extra information")
			}
		}
		if ttl := b.cache.PTTL(ctx, key).Val(); ttl <= 0 || ttl > readyTTL {
			t.Fatal("unexpected retention", ttl)
		}
	}
}

func TestReadyReplayCoalescingAndCompartment(t *testing.T) {
	b := readyFixture(t, "streams")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c, err := traffic.ForOwner("drill_queue", "drill_owner")
	if err != nil {
		t.Fatal(err)
	}
	shadow, err := traffic.WithContext(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "busy", UserID: "owner"}
	b.Enqueue(shadow, owner)
	b.Enqueue(ctx, api.Scope{TenantID: c.TenantID, UserID: c.UserID})
	if len(b.queue) != 0 || !errors.Is(b.publish(shadow), api.ErrForbidden) {
		t.Fatal("synthetic workload reached the live stream")
	}
	// A single Runtime burst can occupy at most one pending queue slot.
	for range 1000 {
		b.Enqueue(ctx, owner)
	}
	if len(b.queue) != 1 {
		t.Fatal("missing coalesced submission")
	}
	listen := func(load int) <-chan struct{} {
		hints, done := make(chan struct{}, 4), make(chan struct{})
		go func() {
			defer close(done)
			b.Run(ctx, func() { readyHint(hints) }, func() (int, int) { return load, 1 })
		}()
		t.Cleanup(func() { cancel(); <-done })
		return hints
	}
	expect := func(hints <-chan struct{}) {
		t.Helper()
		select {
		case <-hints:
		case <-ctx.Done():
			t.Fatal("no stream wake")
		}
	}
	first := listen(1)
	expect(first)
	if n := b.cache.XLen(ctx, b.keys[0]).Val(); n != 1 {
		t.Fatal("unexpected burst size", n)
	}
	// An independent reader starting after publication replays the hint.
	second := listen(0)
	expect(second)
	// Both replicas must also see a subsequent event on a different shard.
	if err := b.publish(ctx); err != nil {
		t.Fatal(err)
	}
	expect(first)
	expect(second)
	if n := b.cache.XLen(ctx, b.keys[1]).Val(); n != 1 {
		t.Fatal("expected one notification on second shard", n)
	}
}

func TestReadyDualConsumesLegacyPulse(t *testing.T) {
	b := readyFixture(t, "dual")
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	done, hints := make(chan struct{}), make(chan struct{}, 1)
	go func() {
		defer close(done)
		b.Run(ctx, func() { readyHint(hints) }, func() (int, int) { return 0, 1 })
	}()
	defer func() { cancel(); <-done }()
	// The subscription starts asynchronously. Repeat the original Pulse
	// signal until the Runtime has subscribed without writing a stream.
	tick := time.NewTicker(30 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatal("dual Runtime missed the legacy wake")
		case <-hints:
			return
		case <-tick.C:
			if err := b.cache.Publish(ctx, ReadyChannel, "1").Err(); err != nil {
				t.Fatal(err)
			}
		}
	}
}
