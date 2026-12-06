package speculative

import (
	"context"
	"encoding/json"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/security/ifc"
)

func TestConcurrentHintsBeforeGenerationAndWaiterCancellation(t *testing.T) {
	e := New(nil)
	r := fileRequest()
	ctx := t.Context()
	gate := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	r.Generation = func(ctx context.Context) (uint64, bool, error) {
		once.Do(func() { close(started) })
		select {
		case <-gate:
			return 1, true, nil
		case <-ctx.Done():
			return 0, false, ctx.Err()
		}
	}
	var calls atomic.Int32
	read := func(ctx context.Context) (json.RawMessage, error) { calls.Add(1); return readV1(ctx) }
	p := e.Prefetch(ctx, r, read)
	await(t, started)
	var group sync.WaitGroup
	for range 40 {
		group.Add(1)
		go func() {
			defer group.Done()
			if e.Prefetch(ctx, r, read) != p {
				t.Error("generation lookup broke coalescing")
			}
		}()
	}
	group.Wait()
	waiting, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, ok := e.Join(waiting, r); ok {
			t.Error("canceled waiter consumed a result")
		}
	}()
	cancel()
	await(t, done)
	close(gate)
	if _, hit := e.Join(ctx, r); !hit || calls.Load() != 1 {
		t.Fatalf("hit=%v calls=%d", hit, calls.Load())
	}
}

func TestCancellationDetachesOnlyOriginalReservation(t *testing.T) {
	e := New(nil)
	r := fileRequest()
	ctx := t.Context()
	stopped := make(chan struct{})
	p := e.Prefetch(ctx, r, func(work context.Context) (json.RawMessage, error) {
		defer close(stopped)
		<-work.Done()
		return nil, work.Err()
	})
	await(t, p.ready)
	p.Cancel()
	p.Cancel()
	next := e.Prefetch(ctx, r, readV1)
	await(t, stopped)
	if next == nil || p == next {
		t.Fatal("canceled promise reused")
	}
	if _, ok := e.Join(ctx, r); !ok {
		t.Fatal("old cleanup removed the replacement")
	}
	next.Cancel()
	if _, ok := e.Join(ctx, r); ok {
		t.Fatal("canceled cached result returned")
	}
}

func TestTTLAbandonsBlockedWorkAndCompletedResults(t *testing.T) {
	for _, blocked := range []bool{true, false} {
		t.Run(strconv.FormatBool(blocked), func(t *testing.T) {
			e := New(nil)
			if e.ttl != 15*time.Second {
				t.Fatalf("unexpected default TTL %s", e.ttl)
			}
			e.ttl = 75 * time.Millisecond
			ctx := t.Context()
			r := fileRequest()
			p := e.Prefetch(ctx, r, func(work context.Context) (json.RawMessage, error) {
				if blocked {
					<-work.Done()
				}
				return readV1(work)
			})
			if !blocked {
				await(t, p.done)
			}
			await(t, p.ctx.Done())
			if _, ok := e.Join(ctx, r); ok {
				t.Fatal("expired read returned")
			}
			deadline := time.Now().Add(2 * time.Second)
			for {
				e.mu.Lock()
				released := len(e.entries) == 0 && e.workers == 0
				e.mu.Unlock()
				if released {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("expired worker or reservation leaked")
				}
				time.Sleep(time.Millisecond)
			}
		})
	}
}

func TestBackpressureAndFailedGenerationCannotDispatch(t *testing.T) {
	r := fileRequest()
	ctx := t.Context()
	var called atomic.Bool
	read := func(ctx context.Context) (json.RawMessage, error) { called.Store(true); return readV1(ctx) }
	if New(func() bool { return false }).Prefetch(ctx, r, read) != nil {
		t.Fatal("pressure did not shed")
	}
	for _, gen := range []func(context.Context) (uint64, bool, error){
		func(context.Context) (uint64, bool, error) { return 1, false, nil },
		func(context.Context) (uint64, bool, error) { return 1, true, api.ErrConflict },
	} {
		r.Generation = gen
		e := New(nil)
		p := e.Prefetch(ctx, r, read)
		await(t, p.ctx.Done())
		if _, ok := e.Join(ctx, r); ok {
			t.Fatal("ambiguous generation reused")
		}
	}
	if called.Load() {
		t.Fatal("dispatched when unavailable")
	}
}

func TestRecheckBeforeDispatch(t *testing.T) {
	ctx, err := ifc.WithTracker(t.Context(), ifc.State{}, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := fileRequest()
	r.Name = "remote_reader"
	r.RemoteHTTP = true
	r.Arguments = `{"url":"https://other.example/resource"}`
	r.Generation = func(work context.Context) (uint64, bool, error) {
		return 1, true, ifc.Observe(work, "external")
	}
	var called atomic.Bool
	p := New(nil).Prefetch(ctx, r, func(ctx context.Context) (json.RawMessage, error) { called.Store(true); return readV1(ctx) })
	await(t, p.ctx.Done())
	if called.Load() {
		t.Fatal("IFC changed during reservation")
	}
}

func TestBoundsAndFailedReads(t *testing.T) {
	e := New(nil)
	r := fileRequest()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	wait := func(work context.Context) (json.RawMessage, error) { <-work.Done(); return nil, work.Err() }
	for i := range maxWorkers {
		r.Step = i + 1
		if e.Prefetch(ctx, r, wait) == nil {
			t.Fatal("worker slots exhausted early")
		}
	}
	r.Step++
	if e.Prefetch(ctx, r, wait) != nil {
		t.Fatal("accepted unbounded worker")
	}
	cancel()
	for _, read := range []func(context.Context) (json.RawMessage, error){
		func(context.Context) (json.RawMessage, error) { return make(json.RawMessage, maxResultBytes+1), nil },
		func(context.Context) (json.RawMessage, error) { return json.RawMessage("{"), nil },
		func(context.Context) (json.RawMessage, error) { return nil, api.ErrConflict },
		func(context.Context) (json.RawMessage, error) { panic("fixture failure") },
	} {
		e := New(nil)
		p := e.Prefetch(t.Context(), r, read)
		await(t, p.ctx.Done())
		if _, hit := e.Join(t.Context(), r); hit {
			t.Fatal("failed read returned")
		}
	}
}
