package cluster

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

func TestValkeyDEFCONReplicas(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("requires disposable LAMP_TEST_VALKEY_ADDR")
	}
	cfg := defcon.Config{EscalateAfter: 1, Interval: time.Second, Cooldown: 50 * time.Millisecond}
	a, err := Open("redis://"+addr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := Open("redis://"+addr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	a.keys = stateKeys("lamp:drill:{defcon-" + rand.Text() + "}:")
	b.keys = a.keys
	ctx := t.Context()
	defer a.client.Del(ctx, a.keys...)
	if err = a.Check(ctx); err != nil {
		t.Fatal("preflight failed on empty register", err)
	}
	if n, err := a.client.Exists(ctx, a.keys...).Result(); n != 0 || err != nil {
		t.Fatal("preflight initialized shared state", n, err)
	}
	s, born, err := a.Apply(ctx, defcon.Vote, defcon.Normal)
	if err != nil || !born || !s.Manual || s.Level != defcon.SafeReadonly {
		t.Fatal(s, born, err)
	}
	ac, _ := defcon.New(cfg, nil)
	bc, _ := defcon.New(cfg, nil)
	if err = ac.Connect(ctx, a); err != nil {
		t.Fatal(err)
	}
	if err = bc.Connect(ctx, b); err != nil {
		t.Fatal(err)
	}
	if err = ac.ResumeAuto(ctx); err != nil {
		t.Fatal(err)
	}
	if err = ac.Observe(ctx, time.Now(), defcon.Sample{Brownout: true}); err != nil {
		t.Fatal(err)
	}
	if err = bc.Observe(ctx, time.Now(), defcon.Sample{}); err != nil || bc.Current() != defcon.CoreSurvival {
		t.Fatal(bc.Snapshot(), err)
	}
	if err = bc.Override(ctx, defcon.SafeReadonly); err != nil {
		t.Fatal(err)
	}
	if err = ac.Refresh(ctx); err != nil || ac.Current() != defcon.SafeReadonly {
		t.Fatal(ac.Snapshot(), err)
	}
	if err = ac.Observe(ctx, time.Now(), defcon.Sample{}); err != nil || ac.Current() != defcon.SafeReadonly {
		t.Fatal(ac.Snapshot(), err)
	}
	if err = bc.ResumeAuto(ctx); err != nil {
		t.Fatal(err)
	}
	if n, err := a.client.XLen(ctx, a.keys[4]).Result(); err != nil || n < 5 {
		t.Fatal("missing transition receipts", n, err)
	}
	// Ensure a changed override wakes a subscribed replica even without its heartbeat.
	started, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	defer func() { cancel(); <-done }()
	go func() { defer close(done); b.Watch(started, func() { _ = bc.Refresh(started) }) }()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		subs, err := a.client.PubSubNumSub(ctx, a.keys[5]).Result()
		if err != nil {
			t.Fatal(err)
		}
		if subs[a.keys[5]] > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err = ac.Override(ctx, defcon.SafeReadonly); err != nil {
		t.Fatal(err)
	}
	for time.Now().Before(deadline) && bc.Current() != defcon.SafeReadonly {
		time.Sleep(5 * time.Millisecond)
	}
	if bc.Current() != defcon.SafeReadonly {
		t.Fatal("missed override")
	}
	if ttl := a.client.PTTL(ctx, a.keys[0]).Val(); ttl <= 0 || ttl > retention {
		t.Fatal("unbounded control state lifetime", ttl)
	}
	mismatched, err := Open("redis://"+addr, defcon.Config{Interval: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	defer mismatched.Close()
	mismatched.keys = a.keys
	if err := mismatched.Check(ctx); err == nil {
		t.Fatal("preflight accepted an inconsistent control register")
	}
	if err := b.Check(ctx); err != nil {
		t.Fatal("preflight rejected the active deployment", err)
	}
	if _, _, err := mismatched.Apply(ctx, defcon.Manual, defcon.Normal); err == nil {
		t.Fatal("conflicting sampling profile was accepted")
	}
	previous := ac.Snapshot().Revision
	if err := a.client.Del(ctx, a.keys...).Err(); err != nil {
		t.Fatal(err)
	}
	if err := ac.Refresh(ctx); err == nil || !ac.Snapshot().Unavailable {
		t.Fatal("missing control register allowed writes")
	}
	if err := ac.Observe(ctx, time.Now(), defcon.Sample{}); err != nil {
		t.Fatal(err)
	}
	s = ac.Snapshot()
	if s.Unavailable || !s.Manual || s.Level != defcon.SafeReadonly || s.Revision <= previous {
		t.Fatal("reset control register failed to fence previous generation", s)
	}
}
