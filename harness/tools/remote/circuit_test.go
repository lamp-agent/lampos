package remote

import (
	"errors"
	"testing"
	"time"
)

func TestCircuitConsecutiveFailuresAndSingleHalfOpenProbe(t *testing.T) {
	var c circuit
	cfg := Config{FailureThreshold: 2, FailureWindow: time.Second, Cooldown: time.Minute}
	epoch := time.Unix(1000, 0)
	call := func(at time.Duration, s health) {
		t.Helper()
		now := epoch.Add(at)
		id, err := c.admit(now)
		if err != nil {
			t.Fatal(err)
		}
		c.finish(id, now, cfg, s)
	}
	call(0, failed)
	call(2*time.Second, failed)          // the first failure aged out
	call(2100*time.Millisecond, healthy) // a client error still proves reachability
	late, err := c.admit(epoch.Add(2200 * time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	call(2200*time.Millisecond, failed)
	call(2300*time.Millisecond, failed)
	c.finish(late, epoch.Add(2400*time.Millisecond), cfg, healthy)
	if _, err := c.admit(epoch.Add(3 * time.Second)); !errors.Is(err, ErrCircuitOpen) {
		t.Fatal("stale completion closed the circuit")
	}
	at := epoch.Add(2 * time.Minute)
	first, err := c.admit(at)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.admit(at); !errors.Is(err, ErrCircuitOpen) {
		t.Fatal("admitted multiple probes")
	}
	c.finish(first, at, cfg, ignored)
	call(2*time.Minute, healthy)
	call(2*time.Minute, healthy)
}
