package gateway

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/interop"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestInteropBindingMemory(t *testing.T) {
	s := &service{}
	testInteropBindings(t, s, s)
}

func TestInteropBindingPostgres(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for cross-replica task binding")
	}
	dsn = agentFixturePostgres(t, dsn)
	replica := func() *service {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal("invalid test PostgreSQL connection settings")
		}
		t.Cleanup(func() { _ = db.Close() })
		return &service{db: db}
	}
	testInteropBindings(t, replica(), replica())
}

func testInteropBindings(t *testing.T, a, b *service) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
	defer stop()
	c := interop.Caller{Protocol: "a2a", Owner: api.Scope{TenantID: "test", UserID: newUUID()}, AgentID: api.DefaultAgentID}
	var sid string
	if a.db != nil {
		_, room, err := store.NewPostgres(a.db).EnsureDot(ctx, c.Owner)
		if err != nil {
			t.Fatal(err)
		}
		sid = room.ID
	} else {
		sid = newUUID()
	}
	receipt := func() interop.Reply {
		task := interop.Task{SessionID: sid, RunID: newUUID()}
		if a.db != nil {
			if _, err := store.NewPostgres(a.db).CreateRun(ctx, store.Run{ID: task.RunID, SessionID: sid, Owner: c.Owner, Input: []byte("{}")}); err != nil {
				t.Fatal(err)
			}
		}
		return interop.Reply{Task: task}
	}
	never := func(interop.Request, string) (interop.Reply, error) {
		t.Fatal("unbound or conflicting request reached runtime")
		return interop.Reply{}, nil
	}
	original := interop.Request{Action: interop.Submit, TaskID: "client.task-42", Text: "make a report", OperationID: "client-request-1"}
	native := receipt()
	// A runtime can commit and lose the reply before the task mapping is finalized.
	var op string
	lost, cancel := context.WithCancel(ctx)
	defer cancel()
	_, err := a.bindInterop(lost, c, original, func(q interop.Request, id string) (interop.Reply, error) {
		op = q.OperationID
		cancel()
		return native, nil
	})
	if !errors.Is(err, context.Canceled) || len(op) != 64 || !validOperationID(op) {
		t.Fatalf("ambiguous admission: %v", err)
	}
	get := interop.Request{Action: interop.Get, TaskID: original.TaskID}
	if _, err := b.bindInterop(ctx, c, get, never); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("pending task exposed: %v", err)
	}
	for _, edit := range []func(*interop.Request){
		func(q *interop.Request) { q.Text = "other intent" },
		func(q *interop.Request) { q.SessionID = newUUID() },
	} {
		q := original
		edit(&q)
		if _, err := b.bindInterop(ctx, c, q, never); !errors.Is(err, api.ErrConflict) {
			t.Fatalf("rebound pending intent: %v", err)
		}
	}
	// Force two pending retries to race the conditional update. Both callbacks
	// must address the original operation and converge on one immutable receipt.
	var wg sync.WaitGroup
	start := make(chan struct{}, 2)
	release := make(chan struct{})
	for _, srv := range []*service{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			q := original
			q.OperationID = newUUID()
			out, err := srv.bindInterop(ctx, c, q, func(in interop.Request, id string) (interop.Reply, error) {
				if id != "" || in.OperationID != op || in.Action != interop.Submit {
					t.Error("retry changed operation identity")
				}
				start <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
					return interop.Reply{}, ctx.Err()
				}
				return native, nil
			})
			if err != nil || out.Task.ID != original.TaskID || out.Task.RunID != native.Task.RunID || out.Task.SessionID != sid {
				t.Errorf("retry lost receipt: %v", err)
			}
		}()
	}
	for range 2 {
		select {
		case <-start:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(release)
	wg.Wait()
	for _, action := range []string{interop.Submit, interop.Get, interop.Events, interop.Cancel, interop.Respond, interop.PushGet, interop.PushSet} {
		q := original
		q.Action = action
		want := action
		if action == interop.Submit {
			want = interop.Get
		}
		out, err := b.bindInterop(ctx, c, q, func(in interop.Request, id string) (interop.Reply, error) {
			if in.SessionID != sid || id != native.Task.RunID || in.Action != want {
				t.Errorf("%s missing bound identifiers", action)
			}
			return interop.Reply{}, nil
		})
		if err != nil || out.Task.ID != original.TaskID || out.Task.RunID != native.Task.RunID || out.Task.SessionID != sid {
			t.Fatalf("bad %s reply: %v", action, err)
		}
	}
	for _, change := range []func(*interop.Caller){
		func(v *interop.Caller) { v.Owner.TenantID = "foreign" },
		func(v *interop.Caller) { v.Owner.UserID = "foreign" },
		func(v *interop.Caller) { v.AppID = "foreign" },
		func(v *interop.Caller) { v.ActorID = "foreign" },
		func(v *interop.Caller) { v.ActorType = "AGENT" },
		func(v *interop.Caller) { v.AgentID = "foreign" },
		func(v *interop.Caller) { v.Protocol = "mcp" },
	} {
		foreign := c
		change(&foreign)
		if _, err := a.bindInterop(ctx, foreign, get, never); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("task escaped caller: %v", err)
		}
	}
	for _, q := range []interop.Request{
		{Action: interop.Get, TaskID: native.Task.RunID},
		{Action: interop.Respond, TaskID: get.TaskID, SessionID: newUUID()},
	} {
		if _, err := a.bindInterop(ctx, c, q, never); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("wrong task/session accepted: %v", err)
		}
	}

	c.Protocol = "mcp"
	if err := a.interopSession(ctx, c, sid); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("A2A session leaked to MCP: %v", err)
	}
	mcp := interop.Request{Action: interop.Submit, Text: "draft", OperationID: "stable-client-key", SessionID: sid}
	task := receipt()
	out, err := a.bindInterop(ctx, c, mcp, func(q interop.Request, id string) (interop.Reply, error) { return task, nil })
	if err != nil || !strings.HasPrefix(out.Task.ID, "mcp-") || out.Task.SessionID != sid {
		t.Fatalf("MCP receipt: %v", err)
	}
	again, err := b.bindInterop(ctx, c, mcp, func(q interop.Request, id string) (interop.Reply, error) {
		if q.Action != interop.Get || id != task.Task.RunID {
			t.Error("MCP retry started a duplicate task")
		}
		return task, nil
	})
	if err != nil || again.Task.ID != out.Task.ID {
		t.Fatalf("MCP duplicate: %v", err)
	}
	mcp.OperationID = "second-client-key"
	second := receipt()
	if _, err := b.bindInterop(ctx, c, mcp, func(interop.Request, string) (interop.Reply, error) { return second, nil }); err != nil {
		t.Fatal(err)
	}
	if ids, err := a.interopSessions(ctx, c, 20); err != nil || !slices.Equal(ids, []string{sid}) {
		t.Fatalf("expected one distinct session: %v", err)
	}
	if err := b.interopSession(ctx, c, sid); err != nil {
		t.Fatal(err)
	}
	c.ActorID = "foreign"
	if ids, err := a.interopSessions(ctx, c, 20); err != nil || len(ids) != 0 {
		t.Fatalf("unrelated actor discovered sessions: %v", err)
	}
	if err := b.interopSession(ctx, c, sid); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("unrelated actor read session: %v", err)
	}
}
