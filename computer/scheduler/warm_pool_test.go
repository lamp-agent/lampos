package scheduler

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

type poolTestFleet struct {
	replicas [2]FleetStore
	advance  func(time.Duration)
}

func newPoolTestFleet(t *testing.T, persistent bool) poolTestFleet {
	t.Helper()
	var f poolTestFleet
	config := Config{HeartbeatTTL: time.Hour}
	if persistent {
		a, b := schedulerPostgresPools(t)
		// All replicas share an explicit SQL clock in this test schema. The
		// reservation transactions, row locks, and fences remain unchanged.
		_, err := a.ExecContext(t.Context(), `CREATE TABLE pool_test_clock (at_time timestamptz NOT NULL);
			INSERT INTO pool_test_clock VALUES ('2030-01-01T00:00:00Z');
			CREATE FUNCTION clock_timestamp() RETURNS timestamptz LANGUAGE sql STABLE AS $$
				SELECT at_time FROM pool_test_clock $$`)
		if err != nil {
			t.Fatal(err)
		}
		f.replicas[0], err = NewPostgres(a, config)
		if err != nil {
			t.Fatal(err)
		}
		f.replicas[1], err = NewPostgres(b, config)
		if err != nil {
			t.Fatal(err)
		}
		f.advance = func(d time.Duration) {
			if _, err := b.ExecContext(t.Context(), "UPDATE pool_test_clock SET at_time=at_time+$1::bigint*interval '1 microsecond'", d.Microseconds()); err != nil {
				t.Fatal(err)
			}
		}
	} else {
		m, err := NewMemory(config)
		if err != nil {
			t.Fatal(err)
		}
		var elapsed atomic.Int64
		m.now = func() time.Time { return time.Unix(1900000000, elapsed.Load()) }
		f.replicas = [2]FleetStore{m, m}
		f.advance = func(d time.Duration) { elapsed.Add(int64(d)) }
	}
	return f
}

func (f poolTestFleet) heartbeat(t *testing.T, id string) {
	t.Helper()
	if err := f.replicas[0].Heartbeat(t.Context(), Node{ID: id, Capacity: Resources{1000, 1000, 1000}}); err != nil {
		t.Fatal(err)
	}
}

// Track actual prepare/destroy effects separately from successful replies.
// A dropped reply can follow a real effect on the compute node.
type countingWorkers struct {
	mu                           sync.Mutex
	live                         map[string]string
	retired                      map[string]bool
	prepared, destroyed, peak    int
	destroyCalls                 int
	offlineNode                  string
	dropPrepareAck, dropCloseAck bool
}

var errWorkerAck = errors.New("test worker acknowledgement lost")

func (w *countingWorkers) PrepareWorker(ctx context.Context, node, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.live == nil {
		w.live, w.retired = make(map[string]string), make(map[string]bool)
	}
	if w.retired[id] || (w.live[id] != "" && w.live[id] != node) {
		return errors.New("retired worker reused or moved")
	}
	if w.live[id] == "" {
		w.live[id] = node
		w.prepared++
		w.peak = max(w.peak, len(w.live))
	}
	if w.dropPrepareAck {
		w.dropPrepareAck = false
		return errWorkerAck
	}
	return nil
}

func (w *countingWorkers) DestroyWorker(ctx context.Context, node, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.destroyCalls++
	if w.offlineNode != "" && w.offlineNode == node {
		return errWorkerAck
	}
	if w.retired[id] {
		return nil
	}
	if w.live[id] != node || node == "" {
		return errors.New("wrong worker identity")
	}
	delete(w.live, id)
	w.retired[id] = true
	w.destroyed++
	if w.dropCloseAck {
		w.dropCloseAck = false
		return errWorkerAck
	}
	return nil
}

func (w *countingWorkers) check(t *testing.T, prepared, destroyed, maxLive int) {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.prepared != prepared || w.destroyed != destroyed || len(w.live) != prepared-destroyed || w.peak > maxLive {
		t.Fatalf("worker effects: prepared=%d destroyed=%d alive=%d peak=%d", w.prepared, w.destroyed, len(w.live), w.peak)
	}
}

func poolReplicas(t *testing.T, f poolTestFleet, c PoolConfig, workers *countingWorkers) [2]*FleetPool {
	t.Helper()
	var pools [2]*FleetPool
	for i, store := range f.replicas {
		var err error
		pools[i], err = NewFleetPool(c, store, workers)
		if err != nil {
			t.Fatal(err)
		}
	}
	return pools
}

func poolParallel(t *testing.T, n int, fn func(int) error) {
	t.Helper()
	start := make(chan struct{})
	out := make(chan error, n)
	for i := range n {
		go func() { <-start; out <- fn(i) }()
	}
	close(start)
	for range n {
		if err := <-out; err != nil {
			t.Error(err)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
}

func poolCharges(t *testing.T, f poolTestFleet, want int) {
	t.Helper()
	nodes, err := f.replicas[1].Nodes(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var count int
	var used Resources
	for _, n := range nodes {
		count += n.Reservations
		used = used.add(n.Reserved)
	}
	if w := int64(want); count != want || used != (Resources{w, w, w}) {
		t.Fatalf("fleet charges: %d slots, %+v; expected %d", count, used, want)
	}
}

func poolConcurrentContract(t *testing.T, f poolTestFleet) {
	ctx := t.Context()
	f.heartbeat(t, "node")
	w := &countingWorkers{}
	c := PoolConfig{Fleet: "workers", TargetReady: 2, MaxWorkers: 3, Resources: Resources{1, 1, 1}, LeaseTTL: 10 * time.Second}
	p := poolReplicas(t, f, c, w)
	poolParallel(t, 12, func(i int) error { return p[i%2].Reconcile(ctx) })
	w.check(t, 2, 0, 3)
	poolCharges(t, f, 2)

	owner := api.Scope{TenantID: "first", UserID: "alice"}
	var receipts [20]Worker
	poolParallel(t, len(receipts), func(i int) error {
		var err error
		receipts[i], err = p[i%2].Acquire(ctx, owner, "shared-op")
		return err
	})
	fresh := 0
	for _, r := range receipts {
		if r.ID == "" || r.ID != receipts[0].ID || r.NodeID != "node" || r.OperationID != "shared-op" {
			t.Fatal("inconsistent repeated lease", r)
		}
		if !r.Replayed {
			fresh++
		}
	}
	if fresh != 1 {
		t.Fatal("fresh replies for repeated operation", fresh)
	}
	other := api.Scope{TenantID: "second", UserID: "alice"}
	if err := p[1].Finish(ctx, other, "shared-op"); !errors.Is(err, ErrNotFound) {
		t.Fatal("other tenant disposed an existing lease", err)
	}
	peer, err := p[1].Acquire(ctx, other, "shared-op")
	if err != nil || peer.ID == receipts[0].ID || peer.Replayed {
		t.Fatal("tenant assignments merged", peer, err)
	}
	poolParallel(t, 14, func(i int) error { return p[i%2].Reconcile(ctx) })
	w.check(t, 3, 0, 3)
	poolCharges(t, f, 3)
	last, err := p[0].Acquire(ctx, owner, "third")
	if err != nil || last.ID == peer.ID || last.ID == receipts[0].ID {
		t.Fatal("invalid third lease", err)
	}
	if _, err := p[0].Acquire(ctx, owner, "overflow"); !errors.Is(err, ErrCapacity) {
		t.Fatal("fleet exceeded quota", err)
	}
	poolParallel(t, 12, func(i int) error { return p[i%2].Finish(ctx, owner, "shared-op") })
	w.check(t, 3, 1, 3)
	if w.destroyCalls != 1 {
		t.Fatal("redundant acknowledged worker disposals", w.destroyCalls)
	}
	poolCharges(t, f, 2)
	if _, err := p[1].Acquire(ctx, owner, "shared-op"); !errors.Is(err, ErrReleased) {
		t.Fatal("retired operation was reassigned", err)
	}
	if got, err := p[1].Acquire(ctx, other, "shared-op"); err != nil || got.ID != peer.ID || !got.Replayed {
		t.Fatal("peer assignment changed", got, err)
	}
	larger := c
	larger.MaxWorkers++
	different := poolReplicas(t, f, larger, w)
	if err := different[1].Reconcile(ctx); !errors.Is(err, api.ErrConflict) {
		t.Fatal("replica overrode fleet policy", err)
	}
}

func poolLostReceiptContract(t *testing.T, f poolTestFleet) {
	f.heartbeat(t, "node")
	ctx := t.Context()
	owner := api.Scope{TenantID: "tenant", UserID: "alice"}
	w := &countingWorkers{dropPrepareAck: true, dropCloseAck: true}
	c := PoolConfig{Fleet: "workers", TargetReady: 1, MaxWorkers: 1, Resources: Resources{1, 1, 1}}
	p := poolReplicas(t, f, c, w)
	if err := p[0].Reconcile(ctx); !errors.Is(err, errWorkerAck) {
		t.Fatal("lost prepare acknowledgement", err)
	}
	w.check(t, 1, 0, 1)
	poolCharges(t, f, 1)
	if _, err := p[1].Acquire(ctx, owner, "op"); !errors.Is(err, ErrCapacity) {
		t.Fatal("uncertain worker admitted", err)
	}
	if err := p[1].Reconcile(ctx); !errors.Is(err, errWorkerAck) {
		t.Fatal("lost destroy acknowledgement", err)
	}
	w.check(t, 1, 1, 1)
	poolCharges(t, f, 1)
	if err := p[0].Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	w.check(t, 1, 1, 1)
	f.advance(2 * time.Second)
	if err := p[0].Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	w.check(t, 2, 1, 1)
	poolCharges(t, f, 1)
	if _, err := p[0].Acquire(ctx, owner, "op"); err != nil {
		t.Fatal(err)
	}
	if err := p[1].Finish(ctx, owner, "op"); err != nil {
		t.Fatal(err)
	}
	w.check(t, 2, 2, 1)
	poolCharges(t, f, 0)
}

func poolHealthContract(t *testing.T, f poolTestFleet) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "tenant", UserID: "alice"}
	f.heartbeat(t, "a")
	f.heartbeat(t, "b")
	w := &countingWorkers{}
	p := poolReplicas(t, f, PoolConfig{Fleet: "workers", TargetReady: 1, MaxWorkers: 1, Resources: Resources{1, 1, 1}, LeaseTTL: 10 * time.Second}, w)
	if err := p[0].Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.replicas[1].SetDraining(ctx, "a", true); err != nil {
		t.Fatal(err)
	}
	if _, err := p[1].Acquire(ctx, owner, "lease"); !errors.Is(err, ErrCapacity) {
		t.Fatal("draining standby acquired", err)
	}
	if err := p[1].Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	w.check(t, 2, 1, 1)
	assigned, err := p[0].Acquire(ctx, owner, "lease")
	if err != nil || assigned.NodeID != "b" {
		t.Fatal("did not use available peer", assigned, err)
	}
	if interval := p[0].RenewalInterval(); interval <= 0 || interval >= 10*time.Second {
		t.Fatal("renewal is scheduled after expiry", interval)
	}
	f.advance(7 * time.Second)
	foreign := api.Scope{TenantID: "other", UserID: owner.UserID}
	for _, err := range []error{
		p[1].Renew(ctx, foreign, "lease", assigned.ID),
		p[1].Renew(ctx, owner, "other-operation", assigned.ID),
		p[1].Renew(ctx, owner, "lease", "other-worker"),
	} {
		if !errors.Is(err, ErrNotFound) {
			t.Fatal("renewal escaped owner, operation or worker binding", err)
		}
	}
	if err := p[1].Renew(ctx, owner, "lease", assigned.ID); err != nil {
		t.Fatal(err)
	}
	f.advance(4 * time.Second)
	if got, err := p[0].Acquire(ctx, owner, "lease"); err != nil || got.ID != assigned.ID || !got.Replayed {
		t.Fatal("renewal did not retain worker past initial expiry", got, err)
	}
	f.advance(7 * time.Second)
	if err := p[1].Renew(ctx, owner, "lease", assigned.ID); !errors.Is(err, ErrReleased) {
		t.Fatal("expired lease revived by renewal", err)
	}
	if _, err := p[1].Acquire(ctx, owner, "lease"); !errors.Is(err, ErrReleased) {
		t.Fatal("expired owner lease replayed", err)
	}
	if err := p[1].Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	w.check(t, 3, 2, 1)
	if err := p[1].Renew(ctx, owner, "lease", assigned.ID); !errors.Is(err, ErrReleased) {
		t.Fatal("disposed worker revived by renewal", err)
	}
	f.advance(2 * time.Hour)
	if _, err := p[0].Acquire(ctx, owner, "offline"); !errors.Is(err, ErrCapacity) {
		t.Fatal("lost standby acquired", err)
	}
	if err := p[1].Reconcile(ctx); !errors.Is(err, ErrCapacity) {
		t.Fatal("all nodes ineligible", err)
	}
	w.check(t, 3, 3, 1)
	poolCharges(t, f, 0)
	f.advance(2 * time.Second)
	f.heartbeat(t, "b")
	if err := p[0].Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	w.check(t, 4, 3, 1)
	if restored, err := p[0].Acquire(ctx, owner, "offline"); err != nil || restored.NodeID != "b" || restored.ID == assigned.ID {
		t.Fatal("reconnected node did not get a new worker", restored, err)
	}
}

func poolGenerationContract(t *testing.T, f poolTestFleet) {
	ctx := t.Context()
	c := PoolConfig{Fleet: "workers", TargetReady: 1, MaxWorkers: 1, Resources: Resources{1, 1, 1}, LeaseTTL: time.Minute}
	stale, err := f.replicas[0].planSlot(ctx, c, "slot-a")
	if err != nil || stale.id != "slot-a" {
		t.Fatal("first reservation", stale, err)
	}
	f.advance(actionVisibility + time.Second)
	rescued, err := f.replicas[1].planSlot(ctx, c, "unused")
	if err != nil || rescued.id != stale.id || rescued.generation <= stale.generation {
		t.Fatal("missing takeover", rescued, err)
	}
	if err := f.replicas[0].recordSlot(ctx, c, stale, ready, "former-node", 0); !errors.Is(err, api.ErrConflict) {
		t.Fatal("late prepare acknowledgement changed rescued slot", err)
	}
	f.heartbeat(t, "new-node")
	if err := f.replicas[1].recordSlot(ctx, c, rescued, ready, "new-node", 0); err != nil {
		t.Fatal(err)
	}
	w, err := f.replicas[0].claimWorker(ctx, c, api.Scope{TenantID: "org", UserID: "alice"}, "action")
	if err != nil || w.ID != stale.id || w.NodeID != "new-node" {
		t.Fatal("wrong node after takeover", w, err)
	}
}

func poolFailedRetirementContract(t *testing.T, f poolTestFleet) {
	ctx := t.Context()
	f.heartbeat(t, "a")
	w := &countingWorkers{offlineNode: "a"}
	c := PoolConfig{Fleet: "workers", TargetReady: 1, MaxWorkers: 2, Resources: Resources{1, 1, 1}}
	p := poolReplicas(t, f, c, w)
	if err := p[0].Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	f.heartbeat(t, "b")
	if err := f.replicas[1].SetDraining(ctx, "a", true); err != nil {
		t.Fatal(err)
	}
	if err := p[1].Reconcile(ctx); err != nil && !errors.Is(err, errWorkerAck) {
		t.Fatal(err)
	}
	// Reconcile must refill on the healthy peer in this pass, even though
	// there is no acknowledgement or resulting credit for the old worker.
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	peer, err := p[0].Acquire(ctx, owner, "work")
	if err != nil || peer.NodeID != "b" || w.destroyCalls == 0 {
		t.Fatal("failed retirement starved healthy peer", peer, err, w.destroyCalls)
	}
	w.check(t, 2, 0, 2)
	poolCharges(t, f, 2)
	// Force several further retries while the old host remains unreachable.
	// Its charge must continue to count against the hard fleet limit.
	for range 3 {
		f.advance(2 * time.Second)
		if err := p[0].Reconcile(ctx); err != nil && !errors.Is(err, errWorkerAck) {
			t.Fatal(err)
		}
	}
	if w.destroyCalls < 2 {
		t.Fatal("unacknowledged retirement was abandoned")
	}
	w.check(t, 2, 0, 2)
	poolCharges(t, f, 2)
}

func poolQueuedRetirementContract(t *testing.T, f poolTestFleet) {
	ctx := t.Context()
	f.heartbeat(t, "solo")
	w := &countingWorkers{dropCloseAck: true}
	p := poolReplicas(t, f, PoolConfig{Fleet: "workers", TargetReady: 1, MaxWorkers: 1, Resources: Resources{1, 1, 1}}, w)
	if err := p[0].Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "tenant", UserID: "u"}
	const op = "job"
	worker, err := p[0].Acquire(ctx, owner, op)
	if err != nil {
		t.Fatal(err)
	}
	other := api.Scope{TenantID: "other", UserID: "u"}
	if err := p[1].QueueRetirement(ctx, other, op); !errors.Is(err, ErrNotFound) {
		t.Fatal("other owner retired worker", err)
	}
	for _, replica := range p {
		if err := replica.QueueRetirement(ctx, owner, op); err != nil {
			t.Fatal(err)
		}
	}
	if w.destroyCalls != 0 {
		t.Fatal("queued retirement performed a synchronous destroy")
	}
	w.check(t, 1, 0, 1)
	poolCharges(t, f, 1)
	blocked := func() {
		t.Helper()
		if _, err := p[1].Acquire(ctx, owner, op); !errors.Is(err, ErrReleased) {
			t.Fatal("retiring worker returned to original operation", err)
		}
		if err := p[1].Renew(ctx, owner, op, worker.ID); !errors.Is(err, ErrReleased) {
			t.Fatal("retiring worker renewed", err)
		}
		if _, err := p[1].Acquire(ctx, owner, "new-job"); !errors.Is(err, ErrCapacity) {
			t.Fatal("retiring slot reassigned", err)
		}
	}
	blocked()
	// Suppress the normal standby refill so all three resource counters
	// visibly return to zero after the second, successful acknowledgement.
	if err := f.replicas[1].SetDraining(ctx, "solo", true); err != nil {
		t.Fatal(err)
	}
	if err := p[1].Reconcile(ctx); !errors.Is(err, errWorkerAck) {
		t.Fatal("other replica failed to take the queued obligation", err)
	}
	w.check(t, 1, 1, 1)
	poolCharges(t, f, 1)
	blocked()
	f.advance(2 * time.Second)
	if err := p[1].Reconcile(ctx); err != nil && !errors.Is(err, ErrCapacity) {
		t.Fatal(err)
	}
	if w.destroyCalls != 2 {
		t.Fatalf("destroy requests = %d", w.destroyCalls)
	}
	w.check(t, 1, 1, 1)
	poolCharges(t, f, 0)
	blocked()
	if err := p[0].QueueRetirement(ctx, owner, op); err != nil {
		t.Fatal("duplicate retirement after completion", err)
	}
	if w.destroyCalls != 2 {
		t.Fatal("duplicate retirement dispatched another destroy")
	}
}

func poolShrunkNodeContract(t *testing.T, f poolTestFleet) {
	ctx := t.Context()
	f.heartbeat(t, "a")
	w := &countingWorkers{}
	c := PoolConfig{Fleet: "workers", TargetReady: 1, MaxWorkers: 1, Resources: Resources{1, 1, 1}}
	p := poolReplicas(t, f, c, w)
	if err := p[0].Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	f.heartbeat(t, "b")
	// Heartbeats are fresh on both nodes. Other processes now consume all
	// of A's configured memory, despite its ready worker's existing charge.
	small := Node{ID: "a", Capacity: Resources{1000, 1, 1000}, OtherUsed: Resources{MemoryBytes: 1}}
	if err := f.replicas[1].Heartbeat(ctx, small); err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	if got, err := p[1].Acquire(ctx, owner, "work"); !errors.Is(err, ErrCapacity) {
		t.Fatal("acquired overcommitted ready worker", got, err)
	}
	poolCharges(t, f, 1)
	if err := p[1].Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	w.check(t, 2, 1, 1)
	poolCharges(t, f, 1)
	got, err := p[0].Acquire(ctx, owner, "work")
	if err != nil || got.NodeID != "b" || got.Replayed {
		t.Fatal("healthy peer did not replace overcommitted ready worker", got, err)
	}
}

func TestFleetPoolContract(t *testing.T) {
	for _, mode := range []string{"memory", "postgres"} {
		for _, tc := range []struct {
			name string
			test func(*testing.T, poolTestFleet)
		}{
			{"owner_erasure", poolErasureContract},
			{"parallel_admission", poolConcurrentContract},
			{"lost_acknowledgements", poolLostReceiptContract},
			{"drain_and_expiry", poolHealthContract},
			{"abandoned_generation", poolGenerationContract},
			{"failed_retirement_refills_peer", poolFailedRetirementContract},
			{"queued_retirement", poolQueuedRetirementContract},
			{"shrunken_ready_node", poolShrunkNodeContract},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) { tc.test(t, newPoolTestFleet(t, mode == "postgres")) })
		}
	}
}

func poolErasureContract(t *testing.T, f poolTestFleet) {
	ctx := t.Context()
	f.heartbeat(t, "a")
	w := &countingWorkers{}
	p := poolReplicas(t, f, PoolConfig{Fleet: "workers", TargetReady: 2, MaxWorkers: 2, Resources: Resources{1, 1, 1}}, w)
	if err := p[0].Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	alice := api.Scope{TenantID: "tenant", UserID: "alice"}
	bob := api.Scope{TenantID: "other", UserID: "alice"}
	for _, o := range []api.Scope{alice, bob} {
		if _, err := p[0].Acquire(ctx, o, "work"); err != nil {
			t.Fatal(err)
		}
	}
	w.offlineNode = "a"
	if err := p[1].RetireOwner(ctx, alice); err == nil {
		t.Fatal("acknowledged an offline node")
	}
	poolCharges(t, f, 2)
	w.offlineNode = ""
	f.advance(2 * time.Second)
	if err := p[0].Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := p[1].RetireOwner(ctx, alice); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := p[0].Acquire(ctx, alice, "work"); !errors.Is(err, ErrReleased) {
		t.Fatalf("owner's retired work revived: %v", err)
	}
	if other, err := p[0].Acquire(ctx, bob, "work"); err != nil || !other.Replayed {
		t.Fatalf("disrupted unrelated worker: %v", err)
	}
}
