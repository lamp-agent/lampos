package scheduler

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestPlacementPrefersCacheThenWatermark(t *testing.T) {
	now := time.Now()
	capacity := Resources{1000, 1000, 1000}
	var nodes []NodeStatus
	for _, id := range []string{"busy", "empty", "moderate"} {
		nodes = append(nodes, NodeStatus{Node: Node{ID: id, Capacity: capacity}, LastHeartbeat: now})
	}
	nodes[0].Reserved = Resources{700, 700, 700}
	nodes[0].Reservations = 1
	nodes[2].Reserved = Resources{400, 400, 400}
	nodes[2].ActiveSandboxes = 1
	for _, tt := range []struct {
		name, strategy, hint string
		cpu, ram, disk       int64
		want                 string
	}{
		{"pack highest below target", Binpack, "", 50, 50, 50, "busy"},
		{"keep headroom", Binpack, "", 100, 100, 100, "moderate"},
		{"spread empty", Spread, "", 50, 50, 50, "empty"},
		{"local cache above target", Spread, "busy", 200, 200, 200, "busy"},
		{"cache lacks disk", Binpack, "busy", 50, 50, 301, "moderate"},
		{"minimum overshoot", Binpack, "", 800, 50, 50, "empty"},
		{"reject CPU overflow", Binpack, "", math.MaxInt64, 1, 1, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg, _ := (Config{Strategy: tt.strategy}).normalize()
			n, err := choose(cfg, Request{Resources: Resources{tt.cpu, tt.ram, tt.disk}, PreferredNode: tt.hint}, nodes, now)
			if n.ID != tt.want || (tt.want == "" && !errors.Is(err, ErrCapacity)) || (tt.want != "" && err != nil) {
				t.Fatalf("selected %q: %v", n.ID, err)
			}
		})
	}
}

func TestAdmissionKeepsReservationsAcrossHeartbeatAndDrain(t *testing.T) {
	m, err := NewMemory(Config{HeartbeatTTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	m.now = func() time.Time { return now }
	ctx := t.Context()
	node := Node{ID: "first", Capacity: Resources{64, 64, 64}}
	if err := m.Heartbeat(ctx, node); err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "one", UserID: "same-user"}
	req := Request{Owner: owner, SandboxID: "pc", OperationID: "generation-1", Resources: Resources{20, 20, 20}}
	p, err := m.Reserve(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.SetDraining(ctx, node.ID, true); err != nil {
		t.Fatal(err)
	}
	if err := m.Heartbeat(ctx, node); err != nil {
		t.Fatal(err)
	}
	again, err := m.Reserve(ctx, req)
	if err != nil || again != p {
		t.Fatalf("lost idempotent reservation: %v", err)
	}
	modified := req
	modified.Resources.DiskBytes++
	if _, err := m.Reserve(ctx, modified); !errors.Is(err, api.ErrConflict) {
		t.Fatal("changed request", err)
	}
	other := req
	other.Owner.TenantID = "two"
	if err := m.Release(ctx, other.Owner, req.SandboxID, req.OperationID); !errors.Is(err, ErrNotFound) {
		t.Fatal("foreign release", err)
	}
	if _, err := m.Reserve(ctx, other); !errors.Is(err, ErrCapacity) {
		t.Fatal("draining host admitted", err)
	}
	if err := m.SetDraining(ctx, node.ID, false); err != nil {
		t.Fatal(err)
	}
	node.Capacity.MemoryBytes = 8
	if err := m.Heartbeat(ctx, node); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Reserve(ctx, other); !errors.Is(err, ErrCapacity) {
		t.Fatal("shrunk host admitted", err)
	}
	now = now.Add(time.Minute)
	if err := m.Heartbeat(ctx, Node{ID: "cold", Capacity: Resources{64, 64, 64}}); err != nil {
		t.Fatal(err)
	}
	other.PreferredNode = node.ID
	to, err := m.Reserve(ctx, other)
	if err != nil || to.NodeID != "cold" {
		t.Fatalf("cache host expired: %v, %v", to, err)
	}
	for range 2 {
		if err := m.Release(ctx, owner, req.SandboxID, req.OperationID); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := m.Reserve(ctx, req); !errors.Is(err, ErrReleased) {
		t.Fatal("released generation reopened", err)
	}
	states, err := m.Nodes(ctx)
	if err != nil || len(states) != 2 || states[0].Reservations != 1 || states[1].Reservations != 0 || states[1].Reserved != (Resources{}) {
		t.Fatalf("capacity ledger %+v: %v", states, err)
	}
}

func TestMemoryParallelReservationsConserveCapacity(t *testing.T) {
	m, err := NewMemory(Config{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := m.Heartbeat(ctx, Node{ID: "one", Capacity: Resources{8, 8, 8}}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	success := make(chan int, 40)
	for i := range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := m.Reserve(ctx, Request{Owner: api.Scope{TenantID: "t", UserID: "u"}, SandboxID: fmt.Sprint(i), OperationID: "hot", Resources: Resources{1, 1, 1}})
			if err == nil {
				success <- i
			} else if !errors.Is(err, ErrCapacity) {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if len(success) != 8 {
		t.Fatalf("charged %d instead of 8", len(success))
	}
}

func BenchmarkRankFleet(b *testing.B) {
	now := time.Now()
	cfg, _ := (Config{}).normalize()
	for _, size := range []int{32, 1024} {
		nodes := make([]NodeStatus, size)
		for i := range nodes {
			nodes[i] = NodeStatus{Node: Node{ID: fmt.Sprint(i), Capacity: Resources{100, 100, 100}}, LastHeartbeat: now, Reserved: Resources{int64(i % 100), 0, 0}}
		}
		req := Request{Resources: Resources{1, 1, 1}}
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := choose(cfg, req, nodes, now); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// ns/op includes filling and finishing a disposable simulated worker.
// acquire percentiles time just the real, sequential PostgreSQL claim.
func BenchmarkPostgresReadyWorkerCycle(b *testing.B) {
	db, _ := schedulerPostgresPools(b)
	repo, err := NewPostgres(db, Config{HeartbeatTTL: time.Hour})
	if err != nil {
		b.Fatal(err)
	}
	if err := repo.Heartbeat(b.Context(), Node{ID: "bench", Capacity: Resources{4, 4, 4}}); err != nil {
		b.Fatal(err)
	}
	pool, err := NewFleetPool(PoolConfig{Fleet: "bench", Resources: Resources{1, 1, 1}, TargetReady: 1, MaxWorkers: 2}, repo, &countingWorkers{})
	if err != nil {
		b.Fatal(err)
	}
	owner := api.Scope{TenantID: "benchmark", UserID: "local"}
	var samples []int64
	var n int
	for b.Loop() {
		if err := pool.Reconcile(b.Context()); err != nil {
			b.Fatal(err)
		}
		op := strconv.Itoa(n)
		n++
		start := time.Now()
		w, err := pool.Acquire(b.Context(), owner, op)
		elapsed := time.Since(start)
		if err != nil || w.Replayed {
			b.Fatalf("acquire fresh worker: %v", err)
		}
		if len(samples) < 8192 {
			samples = append(samples, elapsed.Nanoseconds())
		}
		if err := pool.Finish(b.Context(), owner, op); err != nil {
			b.Fatal(err)
		}
	}
	slices.Sort(samples)
	if len(samples) > 0 {
		b.ReportMetric(float64(samples[(len(samples)-1)/2])/1000, "acquire-p50-us")
		b.ReportMetric(float64(samples[(95*len(samples)+99)/100-1])/1000, "acquire-p95-us")
	}
}
