package admission

import (
	"errors"
	"math"
	"runtime/debug"
	"sync"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestStreamGateScopesAndIdempotentRelease(t *testing.T) {
	g, err := NewStreamGate(StreamLimits{Process: 3, Tenant: 2, Owner: 1})
	if err != nil {
		t.Fatal(err)
	}
	g.memory = func() (uint64, uint64) { return 0, math.MaxInt64 }
	a := api.Scope{TenantID: "a", UserID: "one"}
	b := api.Scope{TenantID: "a", UserID: "two"}
	other := api.Scope{TenantID: "b", UserID: "one"}
	acquire := func(o api.Scope) *StreamLease {
		t.Helper()
		l, e := g.Acquire(o, EventStream)
		if e != nil {
			t.Fatal(e)
		}
		return l
	}
	reject := func(o api.Scope) {
		t.Helper()
		if _, e := g.Acquire(o, MediaStream); !errors.Is(e, api.ErrQuotaExceeded) {
			t.Fatal(e)
		}
	}
	first := acquire(a)
	reject(a)
	second := acquire(b)
	reject(api.Scope{TenantID: "a", UserID: "three"})
	third := acquire(other)
	if _, err = g.AcquireRelay(EventStream); !errors.Is(err, api.ErrQuotaExceeded) {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() { defer wg.Done(); first.Release() }()
	}
	wg.Wait()
	second.Release()
	third.Release()
	acquire(a).Release()
	if g.total != 0 || g.reserved != 0 || len(g.owners)+len(g.tenants) != 0 {
		t.Fatal("unreleased stream")
	}
	if _, err = g.Acquire(api.Scope{}, EventStream); !errors.Is(err, api.ErrInvalid) {
		t.Fatal(err)
	}
}

func TestMissionOwnerCap(t *testing.T) {
	g, _ := NewStreamGate(DefaultStreamLimits())
	a := api.Scope{TenantID: "one", UserID: "reader"}
	b := api.Scope{TenantID: "two", UserID: "reader"}
	for range 16 {
		l, err := g.Acquire(a, MissionStream)
		if err != nil {
			t.Fatal(err)
		}
		defer l.Release()
	}
	if _, err := g.Acquire(a, MissionStream); !errors.Is(err, api.ErrQuotaExceeded) {
		t.Fatal(err)
	}
	other, err := g.Acquire(b, MissionStream)
	if err != nil {
		t.Fatal(err)
	}
	other.Release()
}

func TestStreamGateGoMemoryWatermarksAndReservations(t *testing.T) {
	g, _ := NewStreamGate(DefaultStreamLimits())
	const limit = 100 << 20
	var used uint64
	g.memory = func() (uint64, uint64) { return used, limit }
	scope := api.Scope{TenantID: "tenant", UserID: "user"}
	normal, err := g.Acquire(scope, EventStream)
	if err != nil || normal.QueueBytes != 512<<10 {
		t.Fatal(normal, err)
	}
	normal.Release()
	used = 75 << 20
	reduced, err := g.Acquire(scope, EventStream)
	if err != nil || reduced.QueueBytes != 64<<10 {
		t.Fatal(reduced, err)
	}
	media, err := g.Acquire(scope, MediaStream)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = g.Acquire(scope, DesktopStream); !errors.Is(err, api.ErrQuotaExceeded) {
		t.Fatal("concurrent reservations exceeded the hard limit")
	}
	media.Release()
	reduced.Release()
	used = 90 << 20
	if _, err = g.Acquire(scope, EventStream); !errors.Is(err, api.ErrQuotaExceeded) {
		t.Fatal("failed to shed at hard limit")
	}
	used = 0
	recovered, err := g.Acquire(scope, DesktopStream)
	if err != nil {
		t.Fatal(err)
	}
	recovered.Release()
}

func TestStreamGateUsesEffectiveRuntimeLimit(t *testing.T) {
	// The runtime soft limit can be set either by GOMEMLIMIT at process start
	// or by the deployment during bootstrap. Observe that same live value.
	const limit int64 = 1 << 40
	previous := debug.SetMemoryLimit(limit)
	defer debug.SetMemoryLimit(previous)
	used, observed := runtimeMemory()
	if used == 0 || observed != uint64(limit) {
		t.Fatalf("runtime memory sample used=%d limit=%d", used, observed)
	}
}

func TestStreamLimitsFromDeployment(t *testing.T) {
	l, err := streamLimits(func(k string) string {
		if k == "LAMP_STREAM_MAX_TENANT" {
			return "7"
		}
		return ""
	})
	if err != nil || l.Tenant != 7 || l.Owner != DefaultStreamLimits().Owner {
		t.Fatal(l, err)
	}
	for _, val := range []string{"0", "-1", "invalid"} {
		if _, err = streamLimits(func(string) string { return val }); err == nil {
			t.Fatal(val)
		}
	}
}
