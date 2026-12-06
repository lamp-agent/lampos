package hands

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
)

var alice = api.Scope{TenantID: "first", UserID: "alex"}
var bob = api.Scope{TenantID: "second", UserID: "alex"}

type observed struct {
	*Mock
	mu   sync.Mutex
	runs []Resource
	wait bool
}

func (o *observed) RunBundle(ctx context.Context, r Resource, q wire.RunRequest, src BundleSource) (wire.Result, error) {
	o.mu.Lock()
	o.runs = append(o.runs, r)
	o.mu.Unlock()
	if o.wait {
		<-ctx.Done()
		return wire.Result{}, ctx.Err()
	}
	return o.Mock.RunBundle(ctx, r, q, src)
}

func fixture(t *testing.T, driver Driver, cfg Config) *Service {
	t.Helper()
	if cfg.HostID == "" {
		cfg.HostID = "fixture"
	}
	if cfg.Workers == 0 {
		cfg.Workers = 1
	}
	if cfg.BundleSource == nil {
		cfg.BundleSource = skillbundle.NewMemory()
	}
	s, err := New(context.Background(), cfg, driver)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func script(t *testing.T, s *Service) wire.RunRequest {
	t.Helper()
	return bundleRequest(t, s.cfg.BundleSource.(*skillbundle.Memory), "example", "scripts/main.py", "print(1)")
}

func TestUserOperationsRejectMissingSessionBeforeDispatch(t *testing.T) {
	driver := &observed{Mock: NewMock()}
	s := fixture(t, driver, Config{})
	ctx := t.Context()
	for _, id := range []string{"", "../another", "NUL"} {
		for _, lane := range []string{wire.WorkerLane, wire.PersonalLane} {
			q := script(t, s)
			q.SessionID, q.Lane = id, lane
			if _, err := s.Run(ctx, alice, q); !errors.Is(err, api.ErrInvalid) {
				t.Errorf("%s session %q: %v", lane, id, err)
			}
		}
		for _, action := range []string{"exec", "install", "snapshot", "screenshot", "view", "takeover", "release"} {
			q := wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: action, SessionID: id, Command: "pwd", Args: []string{"pip"}}
			if _, err := s.Desktop(ctx, alice, q); !errors.Is(err, api.ErrInvalid) {
				t.Errorf("%s session %q: %v", action, id, err)
			}
		}
	}
	if len(driver.runs) != 0 {
		t.Fatalf("unscoped runs reached the driver: %d", len(driver.runs))
	}
}

func TestSingleUseWorkersAndPersonalRouting(t *testing.T) {
	ctx := context.Background()
	m := &observed{Mock: NewMock()}
	s := fixture(t, m, Config{})
	q := script(t, s)
	for _, o := range []api.Scope{alice, bob} {
		if _, err := s.Run(ctx, o, q); err != nil {
			t.Fatal(err)
		}
	}
	q.Lane = wire.PersonalLane
	for _, o := range []api.Scope{alice, alice, bob} {
		if _, err := s.Run(ctx, o, q); err != nil {
			t.Fatal(err)
		}
	}
	r := m.runs
	if len(r) != 5 || r[0].ID == r[1].ID || r[0].Lane != wire.WorkerLane || r[2].ID != r[3].ID || r[2].ID == r[4].ID {
		t.Fatal(r)
	}
	for _, i := range []int{2, 3, 4} {
		if r[i].Lane != wire.PersonalLane || r[i].OwnerKey == "" {
			t.Fatal(r[i])
		}
	}
	w, err := s.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	w.Release()
	w.Release()
	if _, err := w.ExecuteScript(ctx, script(t, s)); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
}

func TestWorkerTimeoutReleasesTheSlot(t *testing.T) {
	m := &observed{Mock: NewMock(), wait: true}
	s := fixture(t, m, Config{})
	q := script(t, s)
	q.TimeoutMS = 40
	for range 2 {
		if _, err := s.Run(context.Background(), alice, q); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	}
	if len(m.runs) != 2 || m.runs[0].ID == m.runs[1].ID {
		t.Fatal(m.runs)
	}
}

func TestPersistentIdlePauseAndOwnerAffinity(t *testing.T) {
	ctx := context.Background()
	s := fixture(t, NewMock(), Config{IdleTimeout: time.Minute})
	for _, o := range []api.Scope{alice, bob} {
		out, err := s.Desktop(ctx, o, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "start"})
		if err != nil || out.State != Running {
			t.Fatal(out, err)
		}
	}
	before, err := s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "status"})
	if err != nil {
		t.Fatal(err)
	}
	s.reap(time.Now().Add(2 * time.Minute))
	paused, err := s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "status"})
	if err != nil || paused.State != Paused {
		t.Fatal(paused, err)
	}
	again, err := s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "start"})
	if err != nil || again.SandboxID != before.SandboxID || again.State != Running {
		t.Fatal(again, err)
	}
	first := fixture(t, NewMock(), Config{HostID: "a", Hosts: []string{"a", "b"}})
	second := fixture(t, NewMock(), Config{HostID: "b", Hosts: []string{"b", "a"}})
	_, e1 := first.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "start"})
	_, e2 := second.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "start"})
	if !((e1 == nil && errors.Is(e2, ErrWrongHost)) || (e2 == nil && errors.Is(e1, ErrWrongHost))) {
		t.Fatal(e1, e2)
	}
}

func TestDesktopCapacityFollowsActiveState(t *testing.T) {
	ctx := context.Background()
	s := fixture(t, NewMock(), Config{MaxDesktops: 1, ReapInterval: time.Hour})
	act := func(owner api.Scope, action string) error {
		t.Helper()
		_, err := s.Desktop(ctx, owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: action})
		return err
	}
	if err := act(alice, "click"); !errors.Is(err, api.ErrInvalid) {
		t.Fatal(err)
	}
	if err := act(bob, "start"); err != nil {
		t.Fatalf("invalid request consumed a slot: %v", err)
	}
	for _, action := range []string{"pause", "stop"} {
		if err := act(alice, "start"); !errors.Is(err, ErrCapacity) {
			t.Fatalf("second active desktop: %v", err)
		}
		if err := act(bob, action); err != nil {
			t.Fatal(err)
		}
		if err := act(alice, "start"); err != nil {
			t.Fatalf("starting after %s: %v", action, err)
		}
		s.reap(time.Now().Add(s.cfg.IdleTimeout))
		if err := act(bob, "start"); err != nil {
			t.Fatalf("resuming after idle reclaim: %v", err)
		}
	}
}

type failedStop struct {
	observed
	fail bool
}

func (d *failedStop) Transition(ctx context.Context, ref Resource, action string) error {
	if action == "stop" && d.fail {
		return ErrUnavailable
	}
	return d.Mock.Transition(ctx, ref, action)
}

func TestTimedOutDesktopRetainsCapacityUntilCleanup(t *testing.T) {
	ctx := context.Background()
	driver := &failedStop{observed: observed{Mock: NewMock(), wait: true}, fail: true}
	s := fixture(t, driver, Config{MaxDesktops: 1, ReapInterval: time.Hour})
	q := script(t, s)
	q.Lane = wire.PersonalLane
	q.TimeoutMS = 40
	if _, err := s.Run(ctx, alice, q); !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrUnavailable) {
		t.Fatalf("script did not surface its deadline and cleanup errors: %v", err)
	}
	start := wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "start"}
	if _, err := s.Desktop(ctx, bob, start); !errors.Is(err, ErrCapacity) {
		t.Fatalf("slot was released before cleanup: %v", err)
	}
	driver.fail = false
	s.reap(time.Now())
	if _, err := s.Desktop(ctx, bob, start); err != nil {
		t.Fatalf("slot was not released after cleanup: %v", err)
	}
}

type failedStart struct {
	*Mock
	state func(context.Context, Resource) (string, error)
}

func (d *failedStart) State(ctx context.Context, ref Resource) (string, error) {
	if ref.OwnerKey == wire.OwnerKey(alice) {
		return d.state(ctx, ref)
	}
	return d.Mock.State(ctx, ref)
}

func (d *failedStart) EnsureDesktop(ctx context.Context, ref Resource) error {
	if ref.OwnerKey == wire.OwnerKey(alice) {
		return ErrUnavailable
	}
	return d.Mock.EnsureDesktop(ctx, ref)
}

func TestFailedStartReconcilesCapacity(t *testing.T) {
	start := wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "start"}
	for _, tc := range []struct {
		name, confirmed string
		failFirstRead   bool
	}{
		{"cancelled state read", Stopped, true},
		{"failed start", Stopped, false},
		{"failed resume", Paused, false},
		{"unknown state", "", false},
		{"actually running", Running, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			reads := 0
			driver := &failedStart{Mock: NewMock()}
			driver.state = func(check context.Context, ref Resource) (string, error) {
				reads++
				if reads == 1 {
					if tc.failFirstRead {
						cancel()
						return "", context.Canceled
					}
					return Stopped, nil
				}
				if _, bounded := check.Deadline(); !bounded || check.Err() != nil {
					t.Fatal("failed start must be reconciled with a fresh, bounded context")
				}
				if tc.confirmed == "" {
					return "", ErrUnavailable
				}
				return tc.confirmed, nil
			}
			s := fixture(t, driver, Config{MaxDesktops: 1, IdleTimeout: time.Hour, ReapInterval: time.Hour})
			if _, err := s.Desktop(ctx, alice, start); err == nil || reads != 2 {
				t.Fatalf("expected failed start and a second state read: %v, reads %d", err, reads)
			}
			other := context.Background()
			_, err := s.Desktop(other, bob, start)
			if tc.confirmed == Paused || tc.confirmed == Stopped {
				if err != nil {
					t.Fatalf("inactive desktop retained its slot: %v", err)
				}
				return
			}
			if !errors.Is(err, ErrCapacity) {
				t.Fatalf("unconfirmed inactive desktop lost its slot: %v", err)
			}
			s.reap(time.Now())
			_, err = s.Desktop(other, bob, start)
			if tc.confirmed == "" && err != nil {
				t.Fatalf("reaper did not resolve the unknown state: %v", err)
			}
			if tc.confirmed == Running && !errors.Is(err, ErrCapacity) {
				t.Fatalf("reaper reclaimed a confirmed running desktop before its idle deadline: %v", err)
			}
		})
	}
}

func TestRestartStopsRunningDesktopsAndKeepsPausedOnes(t *testing.T) {
	driver := NewMock()
	s := fixture(t, driver, Config{HostID: "test"})
	ctx := context.Background()
	for _, o := range []api.Scope{alice, bob} {
		if _, err := s.Desktop(ctx, o, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "start"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Desktop(ctx, bob, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "pause"}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	restarted := fixture(t, driver, Config{HostID: "test"})
	for owner, want := range map[api.Scope]string{alice: Stopped, bob: Paused} {
		status, err := restarted.Desktop(ctx, owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "status"})
		if err != nil || status.State != want {
			t.Fatalf("recovery state %q, want %q: %v", status.State, want, err)
		}
	}
}

func TestDesktopIdleTimeoutStartsAfterStreamCloses(t *testing.T) {
	ctx := context.WithValue(t.Context(), requestSessionKey{}, "primary-alice")
	s := fixture(t, NewMock(), Config{IdleTimeout: time.Minute, ReapInterval: time.Hour})
	view, err := s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "primary-alice", Action: "view"})
	if err != nil {
		t.Fatal(err)
	}
	c, err := s.OpenStream(ctx, alice, "primary-alice", view.LeaseID)
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.desks[view.SandboxID].last = time.Now().Add(-2 * time.Minute)
	s.mu.Unlock()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	check := func(want string, now time.Time) {
		t.Helper()
		s.reap(now)
		status, err := s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "status"})
		if err != nil || status.State != want {
			t.Fatalf("state = %q, want %q: %v", status.State, want, err)
		}
	}
	check(Running, time.Now())
	check(Paused, time.Now().Add(2*time.Minute))
}

func TestLeaseScopeExclusiveControlAndExpiration(t *testing.T) {
	ctx := context.WithValue(t.Context(), requestSessionKey{}, "primary-alice")
	s := fixture(t, NewMock(), Config{LeaseTTL: 300 * time.Millisecond})
	view, err := s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "primary-alice", Action: "view"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.OpenStream(ctx, bob, "primary-alice", view.LeaseID); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	c, err := s.OpenStream(ctx, alice, "primary-alice", view.LeaseID)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	buf := make([]byte, 12)
	if _, err = io.ReadFull(c, buf); err != nil || string(buf) != "RFB 003.008\n" {
		t.Fatal(string(buf), err)
	}
	if _, err = s.OpenStream(ctx, alice, "primary-alice", view.LeaseID); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	takeover, err := s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "primary-alice", Action: "takeover"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "primary-alice", Action: "takeover"}); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	if _, err = s.Desktop(ctx, bob, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "primary-alice", Action: "release", LeaseID: takeover.LeaseID}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	if _, err = s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "primary-alice", Action: "release", LeaseID: takeover.LeaseID}); err != nil {
		t.Fatal(err)
	}
	end := make(chan error, 1)
	go func() {
		_, err := c.Read(buf)
		end <- err
	}()
	select {
	case err := <-end:
		if err == nil {
			t.Fatal("expired stream remained readable")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expired stream remained connected")
	}
}

type slowProvision struct {
	*Mock
	started chan struct{}
	resume  chan struct{}
}

func (d *slowProvision) EnsureDesktop(ctx context.Context, r Resource) error {
	close(d.started)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-d.resume:
	}
	return d.Mock.EnsureDesktop(ctx, r)
}

func TestStatusDuringProvisioning(t *testing.T) {
	d := &slowProvision{Mock: NewMock(), started: make(chan struct{}), resume: make(chan struct{})}
	s := fixture(t, d, Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		_, err := s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "start"})
		errCh <- err
	}()
	select {
	case <-d.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	out, err := s.Desktop(ctx, alice, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "status"})
	close(d.resume)
	if err != nil || out.State != Provisioning {
		t.Fatal(out, err)
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
}

func TestAuthenticatedRPCAndClientRedirects(t *testing.T) {
	s := fixture(t, NewMock(), Config{})
	h, err := s.Handler("secret")
	if err != nil {
		t.Fatal(err)
	}
	up := httptest.NewServer(h)
	defer up.Close()
	c, err := wire.NewClient(up.URL, "secret", up.Client())
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.Run(context.Background(), alice, script(t, s))
	if err != nil || !strings.Contains(out.Stdout, "mock") {
		t.Fatal(out, err)
	}
	unauth, err := wire.NewClient(up.URL, "wrong", up.Client())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = unauth.Run(context.Background(), alice, script(t, s)); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	q := script(t, s)
	q.Lane = "arbitrary"
	if _, err = c.Run(context.Background(), alice, q); !errors.Is(err, api.ErrInvalid) {
		t.Fatal(err)
	}
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, up.URL+"/v1/hands/run", http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	rc, err := wire.NewClient(redirect.URL, "secret", redirect.Client())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = rc.Run(context.Background(), alice, script(t, s)); err == nil {
		t.Fatal("followed redirected internal credentials")
	}
}
