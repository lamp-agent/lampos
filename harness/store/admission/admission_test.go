package admission

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestMemoryAdmissionScopesCancellationAndCleanup(t *testing.T) {
	gate := NewMemoryAdmission()
	owner := api.Scope{TenantID: "a", UserID: "x"}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	hold := make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	defer release()
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- gate.WithSessionWrite(ctx, owner, "p", func(ctx context.Context) error {
			close(started)
			select {
			case <-hold:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("holder never entered")
	}

	for _, other := range []writeKey{
		{api.Scope{TenantID: "b", UserID: "x"}, "p"},
		{api.Scope{TenantID: "a", UserID: "y"}, "p"},
		{owner, "q"},
	} {
		if err := gate.WithSessionWrite(ctx, other.owner, other.session, func(context.Context) error { return nil }); err != nil {
			t.Fatal("unrelated writer blocked", other, err)
		}
	}
	blocked, end := context.WithTimeout(ctx, 75*time.Millisecond)
	defer end()
	err := gate.WithSessionWrite(blocked, owner, "p", func(context.Context) error {
		t.Fatal("entered during another turn")
		return nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := gate.WithSessionWrite(ctx, owner, "p", func(context.Context) error { return nil }); err != nil {
		t.Fatal("could not reacquire", err)
	}
	gate.mu.Lock()
	defer gate.mu.Unlock()
	if len(gate.keys) != 0 {
		t.Fatalf("%d idle keys retained", len(gate.keys))
	}
}

func TestMemoryAdmissionGuardsWholeTurn(t *testing.T) {
	gate := NewMemoryAdmission()
	owner := api.Scope{TenantID: "a", UserID: "x"}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := make(chan struct{})
	var active atomic.Int32
	completed := 0
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			err := gate.WithSessionWrite(ctx, owner, "p", func(context.Context) error {
				if active.Add(1) != 1 {
					t.Error("overlapping callbacks")
				}
				completed++
				active.Add(-1)
				return nil
			})
			if err != nil {
				t.Error(err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if completed != 32 {
		t.Fatalf("expected 32 completed writes, got %d", completed)
	}
}

func TestAdmissionLockKey(t *testing.T) {
	left := pgWriteKey(api.Scope{TenantID: "a:b", UserID: "c"}, "d")
	right := pgWriteKey(api.Scope{TenantID: "a", UserID: "b:c"}, "d")
	if left == right {
		t.Fatal("ambiguous lock key")
	}
}
