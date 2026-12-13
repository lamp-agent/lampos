package durable_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/durable"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func seed(t *testing.T) (*store.Memory, store.Run) {
	t.Helper()
	return seedWithContext(t, t.Context())
}

func seedWithContext(t *testing.T, ctx context.Context) (*store.Memory, store.Run) {
	t.Helper()
	db := store.NewMemory()
	owner := api.Scope{TenantID: "rack", UserID: "scheduler"}
	dot, session, err := db.EnsureDot(context.Background(), owner)
	if err != nil {
		t.Fatal(err)
	}
	run, err := db.CreateRun(ctx, store.Run{
		ID: "c50535dd-5107-4419-a355-7839dc9e1700", Owner: owner, DotID: dot.ID, SessionID: session.ID,
		Input: json.RawMessage(`{"text":"continue"}`), Overrides: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	return db, run
}

func start(t *testing.T, cfg durable.Config) (*durable.Scheduler, context.CancelFunc, <-chan error) {
	t.Helper()
	s, err := durable.NewScheduler(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	return s, cancel, done
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case x := <-ch:
		return x
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for scheduler")
	}
	var zero T
	return zero
}

type idleStore struct {
	entered chan struct{}
}

func TestWriterSaturationRequeuesWithoutCrash(t *testing.T) {
	db, seeded := seed(t)
	completed := make(chan store.Run, 1)
	zero := 0
	_, cancel, done := start(t, durable.Config{
		Store: db, MaxWorkers: 1, LeaseTTL: time.Minute, MaxCrashTakeovers: &zero,
		Execute: func(ctx context.Context, r store.Run) (store.Run, error) {
			if r.CheckpointStep == 0 {
				return db.CommitRunStep(ctx, r, store.RunStep{Status: store.RunRunning, Checkpoint: json.RawMessage(`{"step":1}`)})
			}
			if r.LeaseEpoch == 1 {
				return r, store.ErrSessionWriteCapacity
			}
			next, err := db.CommitRunStep(ctx, r, store.RunStep{Status: store.RunCompleted})
			if err == nil {
				completed <- r
			}
			return next, err
		},
	})
	r := receive(t, completed)
	if r.ID != seeded.ID || r.LeaseEpoch != 2 || r.CrashTakeoverCount != 0 || r.CheckpointStep != 1 || string(r.Checkpoint) != `{"step":1}` {
		t.Fatalf("unexpected retry: %+v", r)
	}
	cancel()
	receive(t, done)
}

func TestRemoteCancellationInterruptsAnActiveStreamBeforeHeartbeat(t *testing.T) {
	db, seeded := seed(t)
	started, stopped := make(chan store.Run, 1), make(chan error, 1)
	cfg := durable.Config{Store: db, WorkerID: "stream-owner", LeaseTTL: time.Minute, HeartbeatInterval: 20 * time.Second, Execute: func(ctx context.Context, r store.Run) (store.Run, error) {
		started <- r
		<-ctx.Done()
		stopped <- context.Cause(ctx)
		return r, ctx.Err()
	}}
	worker, cancel, done := start(t, cfg)
	claim := receive(t, started)
	foreign := claim
	foreign.Owner.UserID = "another-owner"
	foreign.Status = store.RunCanceled
	worker.InterruptRun(foreign)
	if _, err := db.CancelRun(t.Context(), foreign.Owner, seeded.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
	peer, err := durable.NewScheduler(cfg)
	if err != nil {
		t.Fatal(err)
	}
	canceled, err := db.CancelRun(t.Context(), seeded.Owner, seeded.ID)
	if err != nil {
		t.Fatal(err)
	}
	peer.InterruptRun(canceled)
	select {
	case cause := <-stopped:
		if !errors.Is(cause, store.ErrStaleLeaseFence) {
			t.Fatalf("wrong process canceled the stream: %v", cause)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stream outlived the committed cross-replica cancellation")
	}
	if err := db.CheckRunLease(t.Context(), claim); !errors.Is(err, store.ErrStaleLeaseFence) {
		t.Fatal(err)
	}
	cancel()
	receive(t, done)
}

func (s idleStore) ClaimRun(ctx context.Context, _ string, _ time.Duration) (*store.Run, error) {
	close(s.entered)
	<-ctx.Done()
	return nil, ctx.Err()
}
func (idleStore) RenewRunLease(context.Context, store.Run, time.Duration) error {
	panic("unexpected heartbeat")
}
func (idleStore) ReleaseRunLease(context.Context, store.Run) error { panic("unexpected release") }

func TestDrainInterruptsIdleClaimImmediately(t *testing.T) {
	db := idleStore{entered: make(chan struct{})}
	s, _, done := start(t, durable.Config{Store: db, PollInterval: time.Hour, DrainStepTimeout: time.Hour, Execute: func(context.Context, store.Run) (store.Run, error) { panic("unexpected step") }})
	receive(t, db.entered)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if !s.Draining() || s.ActiveSteps() != 0 {
		t.Fatal("idle node still ready or active")
	}
	if err := receive(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestDrainCheckpointsOnlyCurrentStepAndPeerResumes(t *testing.T) {
	const parent = "00-aabbccddeeff00112233445566778899-1020304050607080-01"
	const state = "source=upstream"
	db, seeded := seedWithContext(t, telemetry.Restore(t.Context(), parent, state))
	atStepTwo := make(chan struct{})
	finishTwo := make(chan struct{})
	executed := make(chan int, 5)
	advance := func(ctx context.Context, r store.Run) (store.Run, error) {
		got, carried := telemetry.Serialize(ctx)
		if got != parent || carried != state || r.RunTraceParent != "" {
			t.Error("worker with no exporter lost the upstream context or wrote a synthetic invocation")
		}
		step := r.CheckpointStep + 1
		executed <- step
		status := store.RunRunning
		if step == 5 {
			status = store.RunCompleted
		}
		return db.CommitRunStep(ctx, r, store.RunStep{Status: status, Checkpoint: json.RawMessage(`{}`)})
	}
	a, _, doneA := start(t, durable.Config{Store: db, WorkerID: "A", LeaseTTL: time.Hour, Execute: func(ctx context.Context, r store.Run) (store.Run, error) {
		if r.LeaseEpoch != 1 {
			return r, errors.New("node A changed epoch")
		}
		if r.CheckpointStep == 1 {
			close(atStepTwo)
			select {
			case <-ctx.Done():
				return r, ctx.Err()
			case <-finishTwo:
			}
		}
		return advance(ctx, r)
	}})
	receive(t, atStepTwo)
	a.BeginDrain()
	if !a.Draining() || a.ActiveSteps() != 1 {
		t.Fatal("drain did not stop new work while step 2 remained active")
	}
	close(finishTwo)
	if err := a.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := receive(t, doneA); err != nil {
		t.Fatal(err)
	}
	after, err := db.GetRun(context.Background(), seeded.Owner, seeded.ID)
	if err != nil || after.Status != store.RunQueued || after.CheckpointStep != 2 || after.LeaseOwner != "" {
		t.Fatalf("after drain: %+v, %v", after, err)
	}
	complete := make(chan store.Run, 1)
	b, _, doneB := start(t, durable.Config{Store: db, WorkerID: "B", Execute: func(ctx context.Context, r store.Run) (store.Run, error) {
		if r.LeaseEpoch != 2 || r.CheckpointStep < 2 {
			return r, errors.New("peer restarted completed work")
		}
		next, err := advance(ctx, r)
		if err == nil && next.Status == store.RunCompleted {
			complete <- next
		}
		return next, err
	}})
	if result := receive(t, complete); result.CheckpointStep != 5 {
		t.Fatal(result)
	}
	if err := b.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := receive(t, doneB); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 5; i++ {
		if got := receive(t, executed); got != i {
			t.Fatalf("executed step %d, expected %d", got, i)
		}
	}
}

func TestFrozenWorkerIsFencedAfterPeerRecovery(t *testing.T) {
	db, seeded := seed(t)
	atStep := make(chan struct{})
	thaw := make(chan struct{})
	defer close(thaw)
	outdated := make(chan error, 1)
	leaseTTL := 100 * time.Millisecond
	_, crash, doneA := start(t, durable.Config{Store: db, WorkerID: "A", LeaseTTL: leaseTTL,
		Execute: func(ctx context.Context, r store.Run) (store.Run, error) {
			close(atStep)
			<-ctx.Done()
			<-thaw
			// Even a newly created request from the obsolete process cannot append.
			next, err := db.CommitRunStep(context.Background(), r, store.RunStep{
				Status: store.RunCompleted, Checkpoint: json.RawMessage(`{}`), Events: []harness.SessionEvent{{
					ID: "c50535dd-5107-4419-a355-7839dc9e1701", Role: api.Assistant, Modality: api.Text, Text: "late",
					Owner: r.Owner, DotID: r.DotID, SessionID: r.SessionID,
				}},
			})
			outdated <- err
			return next, err
		}})
	receive(t, atStep)
	crash()
	complete := make(chan store.Run, 1)
	b, _, doneB := start(t, durable.Config{Store: db, WorkerID: "B", LeaseTTL: leaseTTL, PollInterval: 5 * time.Millisecond,
		Execute: func(ctx context.Context, r store.Run) (store.Run, error) {
			next, err := db.CommitRunStep(ctx, r, store.RunStep{Status: store.RunCompleted, Checkpoint: json.RawMessage(`{}`)})
			if err == nil {
				complete <- next
			}
			return next, err
		}})
	result := receive(t, complete)
	if result.LeaseEpoch != 2 || result.CheckpointStep != 1 {
		t.Fatalf("peer result %+v", result)
	}
	thaw <- struct{}{}
	if err := receive(t, outdated); !errors.Is(err, store.ErrStaleLeaseFence) {
		t.Fatalf("late write: %v", err)
	}
	if err := receive(t, doneA); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := b.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := receive(t, doneB); err != nil {
		t.Fatal(err)
	}
	history, err := db.History(context.Background(), seeded.Owner, seeded.SessionID, 0, 20)
	if err != nil || len(history) != 0 {
		t.Fatalf("obsolete worker appended history: %+v, %v", history, err)
	}
}

type observedHeartbeat struct {
	*store.Memory
	renewed chan struct{}
}

func (s observedHeartbeat) RenewRunLease(ctx context.Context, r store.Run, ttl time.Duration) error {
	err := s.Memory.RenewRunLease(ctx, r, ttl)
	if err == nil {
		select {
		case s.renewed <- struct{}{}:
		default:
		}
	}
	return err
}

func TestActiveStepRenewsBeyondItsInitialLeaseAndDrainDeadlineCancelsIt(t *testing.T) {
	db, _ := seed(t)
	observed := observedHeartbeat{db, make(chan struct{}, 1)}
	initial := make(chan store.Run, 1)
	canceled := make(chan error, 1)
	s, _, done := start(t, durable.Config{Store: observed, WorkerID: "running", LeaseTTL: time.Second, HeartbeatInterval: 100 * time.Millisecond, DrainStepTimeout: 20 * time.Millisecond,
		Execute: func(ctx context.Context, r store.Run) (store.Run, error) {
			initial <- r
			<-ctx.Done()
			canceled <- ctx.Err()
			return r, ctx.Err()
		}})
	first := receive(t, initial)
	for time.Now().Before(first.LeaseExpiresAt) {
		receive(t, observed.renewed)
	}
	peer, err := db.ClaimRun(context.Background(), "peer", time.Second)
	if err != nil || peer != nil {
		t.Fatalf("live lease was stolen: %+v, %v", peer, err)
	}
	if err := s.Drain(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain: %v", err)
	}
	if err := receive(t, canceled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := receive(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestTimerWaitSurvivesDrainWithoutAnActiveLease(t *testing.T) {
	db, _ := seed(t)
	waiting := make(chan store.Run, 1)
	leave := make(chan struct{})
	defer close(leave)
	wakeAt := time.Now().UTC().Add(250 * time.Millisecond)
	a, _, doneA := start(t, durable.Config{Store: db, WorkerID: "timer-A", Execute: func(ctx context.Context, r store.Run) (store.Run, error) {
		next, err := db.CommitRunStep(ctx, r, store.RunStep{Status: store.RunWaitingTimer, WakeAt: wakeAt, Checkpoint: json.RawMessage(`{"stage":"timer"}`)})
		if err == nil {
			waiting <- next
			select {
			case <-leave:
			case <-ctx.Done():
			}
		}
		return next, err
	}})
	atWait := receive(t, waiting)
	if atWait.LeaseOwner != "" || !atWait.LeaseExpiresAt.IsZero() || atWait.Status != store.RunWaitingTimer {
		t.Fatal(atWait)
	}
	a.BeginDrain()
	leave <- struct{}{}
	if err := a.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := receive(t, doneA); err != nil {
		t.Fatal(err)
	}
	claimed := make(chan store.Run, 1)
	b, _, doneB := start(t, durable.Config{Store: db, WorkerID: "timer-B", PollInterval: 5 * time.Millisecond, Execute: func(ctx context.Context, r store.Run) (store.Run, error) {
		if time.Now().Before(wakeAt) {
			return r, errors.New("timer was claimed before due")
		}
		next, err := db.CommitRunStep(ctx, r, store.RunStep{Status: store.RunCompleted, Checkpoint: json.RawMessage(`{}`)})
		if err == nil {
			claimed <- r
		}
		return next, err
	}})
	peer := receive(t, claimed)
	if peer.LeaseEpoch != 2 || peer.CheckpointStep != 1 || string(peer.Checkpoint) != `{"stage":"timer"}` {
		t.Fatal(peer)
	}
	if err := b.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := receive(t, doneB); err != nil {
		t.Fatal(err)
	}
}

func TestDrainDeadlineRevokesLeaseBeforeUnresponsiveStepReturns(t *testing.T) {
	db, _ := seed(t)
	frozen := make(chan struct{})
	thaw := make(chan struct{})
	defer close(thaw)
	late := make(chan error, 1)
	s, _, done := start(t, durable.Config{Store: db, WorkerID: "old", LeaseTTL: time.Hour, DrainStepTimeout: 20 * time.Millisecond,
		Execute: func(_ context.Context, r store.Run) (store.Run, error) {
			close(frozen)
			<-thaw
			next, err := db.CommitRunStep(context.Background(), r, store.RunStep{Status: store.RunCompleted})
			late <- err
			return next, err
		}})
	receive(t, frozen)
	if err := s.Drain(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	recovered, err := db.ClaimRun(context.Background(), "new", time.Minute)
	if err != nil || recovered == nil || recovered.LeaseEpoch != 2 || recovered.CheckpointStep != 0 {
		t.Fatalf("did not hand off at the drain deadline: %+v, %v", recovered, err)
	}
	thaw <- struct{}{}
	if err := receive(t, late); !errors.Is(err, store.ErrStaleLeaseFence) {
		t.Fatal("late callback passed fence", err)
	}
	if err := receive(t, done); err != nil {
		t.Fatal(err)
	}
}

type unavailableRelease struct{ *store.Memory }

func (unavailableRelease) ReleaseRunLease(ctx context.Context, _ store.Run) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestDrainDeadlineBoundsReleaseWhenPrimaryUnavailable(t *testing.T) {
	db, _ := seed(t)
	frozen := make(chan struct{})
	thaw := make(chan struct{})
	defer close(thaw)
	s, _, done := start(t, durable.Config{Store: unavailableRelease{db}, LeaseTTL: 100 * time.Millisecond, DrainStepTimeout: 10 * time.Millisecond,
		Execute: func(ctx context.Context, r store.Run) (store.Run, error) { close(frozen); <-thaw; return r, ctx.Err() }})
	receive(t, frozen)
	released := make(chan error, 1)
	go func() { released <- s.Drain(context.Background()) }()
	select {
	case err := <-released:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked drain on unavailable database")
	}
	thaw <- struct{}{}
	if err := receive(t, done); err != nil {
		t.Fatal(err)
	}
}
