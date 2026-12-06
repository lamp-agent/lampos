package routing

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/computer/edge/transport"
	"github.com/redis/go-redis/v9"
)

type testChannel struct {
	done chan struct{}
	once sync.Once
	call func(context.Context, edge.Request) (edge.Response, error)
}

func (c *testChannel) Close() error          { c.once.Do(func() { close(c.done) }); return nil }
func (c *testChannel) Done() <-chan struct{} { return c.done }
func (c *testChannel) Call(ctx context.Context, q edge.Request) (edge.Response, error) {
	return c.call(ctx, q)
}

func TestEdgeReadReconnectAcrossGatewaysFencesOldDisconnect(t *testing.T) {
	for _, driver := range []string{"memory", "valkey"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			var directory Directory = NewMemoryDirectory()
			var kv *redis.Client
			if driver == "valkey" {
				addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
				if addr == "" {
					t.Skip("requires LAMP_TEST_VALKEY_ADDR")
				}
				kv = redis.NewClient(&redis.Options{Addr: addr})
				defer kv.Close()
				directory = NewValkeyDirectory(kv)
			}
			scope := api.Scope{TenantID: "tenant", UserID: fmt.Sprintf("paired-%d", time.Now().UnixNano())}
			q := edge.Request{DeviceID: "device", MountID: "repo", SessionID: "session", AgentID: "agent", AgentVersion: 1, RunID: "run", LeaseEpoch: 1, Operation: edge.Read, Path: "README.md", ToolCallID: "call", Owner: scope, Passport: "test"}
			var current atomic.Value
			current.Store(Route{"g1", "one"})
			check := func(_ context.Context, o api.Scope, device string, at Route) error {
				if scope != o || device != q.DeviceID {
					return api.ErrForbidden
				}
				if current.Load().(Route) != at {
					return ErrDisconnected
				}
				return nil
			}
			authorize := func(ctx context.Context, at Route, v edge.Request) error {
				if v.Owner != scope || v.Passport != "test" {
					return api.ErrForbidden
				}
				return check(ctx, v.Owner, v.DeviceID, at)
			}
			g1, _ := New("g1", directory, time.Second, check, authorize, nil)
			g2, _ := New("g2", directory, time.Second, check, authorize, nil)
			replicas := map[string]*Router{"g1": g1, "g2": g2}
			runtime, _ := New("", directory, time.Second, check, authorize, func(ctx context.Context, at Route, v edge.Request) (edge.Response, error) {
				return replicas[at.Gateway].Local(ctx, at, v)
			})
			var calls atomic.Int32
			entered := make(chan struct{})
			resumed := make(chan error, 1)
			first := &testChannel{done: make(chan struct{})}
			first.call = func(ctx context.Context, v edge.Request) (edge.Response, error) {
				calls.Add(1)
				close(entered)
				select {
				case <-first.Done():
					return edge.Response{}, transport.ErrDisconnected
				case <-ctx.Done():
					return edge.Response{}, ctx.Err()
				}
			}
			old, err := g1.Attach(ctx, scope, q.DeviceID, q.MountID, "one", first)
			if err != nil {
				t.Fatal(err)
			}
			go func() {
				v, err := runtime.Dispatch(ctx, scope, q)
				if err == nil && string(v.Content) != "from new connection" {
					err = errors.New("unexpected content")
				}
				resumed <- err
			}()
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("old stream did not start")
			}
			first.Close()
			current.Store(Route{"g2", "two"})
			second := &testChannel{done: make(chan struct{}), call: func(_ context.Context, v edge.Request) (edge.Response, error) {
				calls.Add(1)
				if !reflect.DeepEqual(v, q) {
					return edge.Response{}, api.ErrForbidden
				}
				return edge.Response{Content: []byte("from new connection")}, nil
			}}
			active, err := g2.Attach(ctx, scope, q.DeviceID, q.MountID, "two", second)
			if err != nil {
				t.Fatal(err)
			}
			defer active.Disconnect(ctx)
			if e := old.Refresh(ctx); !errors.Is(e, ErrDisconnected) {
				t.Fatalf("superseded heartbeat: %v", e)
			}
			if err := old.Disconnect(ctx); err != nil {
				t.Fatal(err)
			}
			if err := active.Refresh(ctx); err != nil {
				t.Fatal("old cleanup removed new route", err)
			}
			if kv != nil {
				ttl, err := kv.TTL(ctx, routeKey(scope, q.DeviceID)).Result()
				if err != nil || ttl < 25*time.Second || ttl > RouteTTL {
					t.Fatalf("route TTL %s, %v", ttl, err)
				}
			}
			if e := <-resumed; e != nil || calls.Load() != 2 {
				t.Fatal("failed to resume read", e, calls.Load())
			}
			bad := q
			bad.MountID = "other"
			if _, e := runtime.Dispatch(ctx, scope, bad); !errors.Is(e, api.ErrForbidden) {
				t.Fatalf("used other mount: %v", e)
			}
			other := scope
			other.TenantID = "other"
			if _, e := runtime.Dispatch(ctx, other, q); !errors.Is(e, api.ErrForbidden) {
				t.Fatalf("other owner: %v", e)
			}
			if at, e := directory.Lookup(ctx, other, q.DeviceID); e != nil || at != (Route{}) {
				t.Fatalf("lookup crossed tenant: %v %v", at, e)
			}
			bad = q
			bad.Operation = "connect"
			if _, e := runtime.Dispatch(ctx, scope, bad); !errors.Is(e, api.ErrForbidden) {
				t.Fatal("unexpected operation", e)
			}
		})
	}
}

func TestMemoryEdgeRouteExpiryFencesHeartbeat(t *testing.T) {
	d := NewMemoryDirectory()
	now := time.Now()
	d.now = func() time.Time { return now }
	ctx := t.Context()
	o := api.Scope{TenantID: "t", UserID: "u"}
	at := Route{"gateway", "one"}
	if ok, e := d.Replace(ctx, o, "device", Route{}, at); e != nil || !ok {
		t.Fatal(e)
	}
	now = now.Add(RouteTTL)
	if ok, e := d.Refresh(ctx, o, "device", at); e != nil || ok {
		t.Fatal("expired route resurrected", e)
	}
	if route, e := d.Lookup(ctx, o, "device"); e != nil || route != (Route{}) {
		t.Fatal(route, e)
	}
}

func TestEdgeMutationNeverRetriesAfterLosingReply(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "tenant", UserID: "owner"}
	dir := NewMemoryDirectory()
	at := Route{Gateway: "peer", Generation: "one"}
	if ok, err := dir.Replace(ctx, owner, "device", Route{}, at); !ok || err != nil {
		t.Fatalf("register route: %v, %v", ok, err)
	}
	calls := 0
	r, err := New("", dir, time.Second,
		func(context.Context, api.Scope, string, Route) error { return nil },
		func(context.Context, Route, edge.Request) error { return nil },
		func(context.Context, Route, edge.Request) (edge.Response, error) {
			calls++
			return edge.Response{}, ErrDisconnected
		})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	q := edge.Request{Owner: owner, DeviceID: "device", MountID: "repo", SessionID: "session", RunID: "run",
		AgentID: "agent", AgentVersion: 1, LeaseEpoch: 1, ToolCallID: "call", Operation: edge.Delete, Path: "draft", Passport: "signed"}
	if _, err := r.Dispatch(ctx, owner, q); !errors.Is(err, ErrDisconnected) || calls != 1 {
		t.Fatalf("lost reply: calls %d, error %v", calls, err)
	}
}

func TestEdgeExecStopsWhenLeaseRevoked(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	q := edge.Request{Owner: api.Scope{TenantID: "tenant", UserID: "owner"}, DeviceID: "device", MountID: "repo", SessionID: "session",
		RunID: "run", AgentID: "agent", AgentVersion: 1, LeaseEpoch: 1, ToolCallID: "call", Operation: edge.Exec, Argv: []string{"pwd"}, Cwd: ".", ApprovalID: "approved", Passport: "signed"}
	var revoked atomic.Bool
	r, err := New("gateway", NewMemoryDirectory(), 0, func(context.Context, api.Scope, string, Route) error { return nil },
		func(context.Context, Route, edge.Request) error {
			if revoked.Load() {
				return api.ErrForbidden
			}
			return nil
		}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	ch := &testChannel{done: make(chan struct{}), call: func(ctx context.Context, _ edge.Request) (edge.Response, error) {
		revoked.Store(true)
		<-ctx.Done()
		return edge.Response{}, ctx.Err()
	}}
	lease, err := r.Attach(ctx, q.Owner, q.DeviceID, q.MountID, "one", ch)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Disconnect(ctx)
	if _, err := r.Dispatch(ctx, q.Owner, q); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("revoked running command: %v", err)
	}
}

func TestEdgeDisconnectedReadExpiresOrCancelsPromptly(t *testing.T) {
	ctx := t.Context()
	q := edge.Request{DeviceID: "device", MountID: "repo", SessionID: "session", AgentID: "agent", AgentVersion: 1, RunID: "run", LeaseEpoch: 1, Operation: edge.List, Path: ".", ToolCallID: "call", Owner: api.Scope{TenantID: "t", UserID: "u"}, Passport: "signed"}
	check := func(context.Context, api.Scope, string, Route) error { return nil }
	auth := func(context.Context, Route, edge.Request) error { return nil }
	runtime, e := New("", NewMemoryDirectory(), 50*time.Millisecond, check, auth, nil)
	if e != nil {
		t.Fatal(e)
	}
	if _, e := runtime.Dispatch(ctx, q.Owner, q); !errors.Is(e, ErrDisconnected) {
		t.Fatalf("unavailable device did not time out: %v", e)
	}
	stopped, stop := context.WithCancel(ctx)
	stop()
	if _, e := runtime.Dispatch(stopped, q.Owner, q); !errors.Is(e, context.Canceled) {
		t.Fatalf("canceled call remained queued: %v", e)
	}
}

func TestEdgeReadDropsReplyIfOwnerRevokesDuringRead(t *testing.T) {
	ctx := t.Context()
	dir := NewMemoryDirectory()
	var revoked atomic.Bool
	q := edge.Request{DeviceID: "device", MountID: "repo", SessionID: "session", AgentID: "agent", AgentVersion: 1, RunID: "run", LeaseEpoch: 1, Operation: edge.Read, Path: "notes", ToolCallID: "call", Owner: api.Scope{TenantID: "t", UserID: "u"}, Passport: "signed"}
	r, e := New("gateway", dir, time.Second, func(context.Context, api.Scope, string, Route) error { return nil }, func(context.Context, Route, edge.Request) error {
		if revoked.Load() {
			return api.ErrForbidden
		}
		return nil
	}, nil)
	if e != nil {
		t.Fatal(e)
	}
	ch := &testChannel{done: make(chan struct{}), call: func(context.Context, edge.Request) (edge.Response, error) {
		revoked.Store(true)
		return edge.Response{Content: []byte("private")}, nil
	}}
	lease, e := r.Attach(ctx, q.Owner, q.DeviceID, q.MountID, "one", ch)
	if e != nil {
		t.Fatal(e)
	}
	defer lease.Disconnect(ctx)
	response, e := r.Dispatch(ctx, q.Owner, q)
	if !errors.Is(e, api.ErrForbidden) || len(response.Content) != 0 {
		t.Fatal("revoked result escaped", e, response)
	}
}
