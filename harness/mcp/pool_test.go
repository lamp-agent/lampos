package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/tools"
	"github.com/lamp-agent/lampos/providers"
)

type pooledPeer struct {
	closed   *atomic.Int32
	exchange func(context.Context, Message) (json.RawMessage, error)
}

func (p pooledPeer) Close() error { p.closed.Add(1); return nil }
func (p pooledPeer) Exchange(ctx context.Context, m Message) (json.RawMessage, error) {
	switch m.Method {
	case "server/discover":
		return json.RawMessage(`{"resultType":"complete","supportedVersions":["2026-07-28"],"capabilities":{"tools":{}}}`), nil
	case "tools/list", "tools/call":
		return p.exchange(ctx, m)
	}
	return nil, errors.New("unexpected RPC on modern transport")
}

const cachedSchema = `{"resultType":"complete","ttlMs":60000,"tools":[{"name":"read","inputSchema":{"type":"object"}}]}`

func fixtureServer(name string, connect Connect) Server {
	return Server{Name: name, Protocol: Auto, Timeout: 3 * time.Second, Connect: connect,
		Grants: []Grant{{TenantID: owner.TenantID, UserID: owner.UserID, Tools: []string{"read"}}}}
}

func TestMCPDiscoveryParallelBoundAndCacheCoalescing(t *testing.T) {
	var closed, connected, listed atomic.Int32
	started := make(chan struct{}, 20)
	release := make(chan struct{})
	var servers []Server
	for i := range 12 {
		servers = append(servers, fixtureServer(fmt.Sprintf("server%02d", i), func(context.Context, api.Scope) (Transport, error) {
			connected.Add(1)
			return pooledPeer{&closed, func(ctx context.Context, m Message) (json.RawMessage, error) {
				listed.Add(1)
				started <- struct{}{}
				select {
				case <-release:
					return json.RawMessage(cachedSchema), nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}}, nil
		}))
	}
	r, err := NewRegistry(servers)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	defer r.Close()
	var peers sync.WaitGroup
	query := func() {
		defer peers.Done()
		defs, err := r.List(ctx, owner)
		if err != nil || len(defs) != len(servers) {
			t.Error("incomplete discovery", err, len(defs))
			return
		}
		for i, d := range defs {
			if d.Name != Alias(servers[i].Name, "read") || d.Parameters[0] != '{' {
				t.Error("unstable or shared schema", d.Name)
			}
			d.Parameters[0] = '!'
		}
	}
	peers.Add(1)
	go query()
	for range 8 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("discovery was serial or stalled")
		}
	}
	if len(started) != 0 || connected.Load() != 8 {
		t.Fatal("unbounded discovery", connected.Load())
	}
	for range 6 {
		peers.Add(1)
		go query()
	}
	close(release)
	peers.Wait()
	if listed.Load() != 12 || connected.Load() != 12 {
		t.Fatal("duplicate discoveries", listed.Load(), connected.Load())
	}
	r.Close()
	if closed.Load() != 12 {
		t.Fatal("transports not closed", closed.Load())
	}
	if _, err := r.List(ctx, owner); err == nil {
		t.Fatal("closed registry accepted work")
	}
}

func TestMCPLeasePartitionsAndExpiry(t *testing.T) {
	var connect, list, closeCount atomic.Int32
	other := api.Scope{TenantID: "different", UserID: owner.UserID}
	s := fixtureServer("service", func(_ context.Context, o api.Scope) (Transport, error) {
		connect.Add(1)
		return pooledPeer{&closeCount, func(ctx context.Context, m Message) (json.RawMessage, error) {
			list.Add(1)
			return fmt.Appendf(nil, `{"resultType":"complete","ttlMs":30000,"cacheScope":"public","tools":[{"name":"read","description":%q,"inputSchema":{"type":"object"}}]}`, o.TenantID), nil
		}}, nil
	})
	s.Grants = append(s.Grants, Grant{TenantID: other.TenantID, UserID: other.UserID, Tools: []string{"read"}})
	r, err := NewRegistry([]Server{s})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	caller := tools.MCPCaller{AgentID: "one", Version: 1, Authority: 1, SessionID: "first"}
	query := func(o api.Scope) {
		t.Helper()
		defs, err := r.List(tools.WithMCPCaller(t.Context(), caller), o)
		if err != nil || len(defs) != 1 || defs[0].Description != o.TenantID {
			t.Fatal("scope mismatch", defs, err)
		}
	}
	query(owner)
	query(other)
	query(owner)
	caller.AgentID = "two"
	query(owner)
	caller.Authority++
	query(owner)
	caller.SessionID = "another"
	query(owner)
	slot := r.servers[0].slots[owner]
	slot.gate <- struct{}{}
	slot.peer.freshUntil = time.Time{}
	<-slot.gate
	query(owner)
	if connect.Load() != 5 || list.Load() != 6 || closeCount.Load() != 3 {
		t.Fatal("wrong transport or schema lifetime", connect.Load(), list.Load(), closeCount.Load())
	}
}

func TestMCPDynamicRevocationDuringDiscovery(t *testing.T) {
	var lost, calls atomic.Bool
	var closed atomic.Int32
	s := fixtureServer("service", func(context.Context, api.Scope) (Transport, error) {
		return pooledPeer{&closed, func(_ context.Context, m Message) (json.RawMessage, error) {
			if m.Method == "tools/call" {
				calls.Store(true)
			}
			lost.Store(true)
			return json.RawMessage(cachedSchema), nil
		}}, nil
	})
	s.Mounted = func(context.Context, api.Scope, tools.MCPCaller, string) (string, error) {
		if lost.Load() {
			return "replacement", nil
		}
		return "initial", nil
	}
	r, err := NewRegistry([]Server{s})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := r.Invoke(t.Context(), owner, providers.ToolCall{Name: Alias("service", "read"), Arguments: "{}"}); !errors.Is(err, api.ErrForbidden) || calls.Load() || closed.Load() != 1 {
		t.Fatal("changed generation was dispatched", err, calls.Load())
	}
}

func TestMCPShortestPageTTLAndNoCallReplay(t *testing.T) {
	var calls, closed atomic.Int32
	var methods []string
	s := fixtureServer("service", func(context.Context, api.Scope) (Transport, error) {
		return pooledPeer{&closed, func(_ context.Context, m Message) (json.RawMessage, error) {
			methods = append(methods, m.Method)
			if m.Method == "tools/call" {
				calls.Add(1)
				return nil, errors.New("ambiguous outcome")
			}
			var params map[string]any
			if err := json.Unmarshal(m.Params, &params); err != nil {
				return nil, err
			}
			if params["cursor"] == "next" {
				return json.RawMessage(cachedSchema), nil
			}
			return json.RawMessage(`{"resultType":"complete","ttlMs":0,"nextCursor":"next","tools":[]}`), nil
		}}, nil
	})
	r, err := NewRegistry([]Server{s})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err = r.List(t.Context(), owner); err != nil {
		t.Fatal(err)
	}
	_, err = r.Invoke(t.Context(), owner, providers.ToolCall{Name: Alias("service", "read"), Arguments: "{}"})
	if err == nil || closed.Load() != 1 || calls.Load() != 1 || !slices.Equal(methods, []string{"tools/list", "tools/list", "tools/list", "tools/list", "tools/call"}) {
		t.Fatal("unexpected call or stale catalog retained", methods, err)
	}
}
