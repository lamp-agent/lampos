package gateway

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	policy "github.com/lamp-agent/lampos/api/interop"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/gateway/interop"
	"github.com/lamp-agent/lampos/gateway/interop/mcp"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/redis/go-redis/v9"
)

func TestInteropMCPValkeySessionAcrossGateways(t *testing.T) {
	addr := edgeTestValkey(t)
	owner := api.Scope{TenantID: "mcp-peers", UserID: newUUID()}
	other := api.Scope{TenantID: owner.TenantID, UserID: newUUID()}
	const viewer = "test-mcp-owner"
	const stranger = "test-mcp-other"
	replica := func() (interopClient, *redis.Client) {
		cache := redis.NewClient(&redis.Options{Addr: addr})
		t.Cleanup(func() { cache.Close() })
		repo := store.NewMemory()
		s := &service{roles: Roles{Gateway: true, Harness: true}, repo: repo, agents: repo.AgentRegistry(), runs: repo, interopLedger: quota.NewMemory(), cache: cache,
			access: &access{keys: []credentials{{owner, sha256.Sum256([]byte(viewer))}, {other, sha256.Sum256([]byte(stranger))}}}}
		s.config.Storage.Driver = "memory"
		s.interopPolicy.configs = map[string]policy.Config{api.DefaultAgentID: {MCPServerEnabled: true, RateLimitRPM: 1000}}
		mux := http.NewServeMux()
		s.mountInterop(mux)
		server := httptest.NewServer(mux)
		t.Cleanup(server.Close)
		return interopClient{splitAgentClient: splitAgentClient{t, server.URL, viewer}, path: "/mcp/v1/agents/" + api.DefaultAgentID}, cache
	}
	a, cache := replica()
	b, _ := replica()
	a = a.initialize()
	b.session = a.session
	foreign := b
	foreign.token = stranger
	foreign.post("ping", "foreign", map[string]any{}, false, "", 404).Body.Close()
	b.checkTools()
	b.rpc("ping", "ping", map[string]any{}, nil)

	ref := mcp.SessionRef{Owner: owner, Key: (interop.Caller{Owner: owner, AgentID: api.DefaultAgentID, Protocol: "mcp"}).Key(), ID: sha256.Sum256([]byte(a.session))}
	keys, err := mcpSessionKeys(t.Context(), ref)
	if err != nil {
		t.Fatal(err)
	}
	until, err := cache.PExpireTime(t.Context(), keys.session).Result()
	if err != nil || time.Until(time.UnixMilli(until.Milliseconds())) < 29*time.Minute {
		t.Fatal("missing fixed session lifetime", until, err)
	}
	b.rpc("logging/setLevel", "log", map[string]string{"level": "error"}, nil)
	var state cachedMCPSession
	encoded, err := cache.Get(t.Context(), keys.session).Bytes()
	if err != nil || json.Unmarshal(encoded, &state) != nil || state.Level != 4 {
		t.Fatal("peer log level", state.Level, err)
	}
	after, err := cache.PExpireTime(t.Context(), keys.session).Result()
	if err != nil || until != after {
		t.Fatal("RPC extended session lifetime", after, err)
	}
	b.terminate()
	a.post("ping", "deleted", map[string]any{}, false, "", 404).Body.Close()

	a.session = ""
	a = a.initialize()
	ref.ID = sha256.Sum256([]byte(a.session))
	keys, err = mcpSessionKeys(t.Context(), ref)
	if err != nil {
		t.Fatal(err)
	}
	// Erasure fences the published handle and racing admissions on every replica.
	fence := ownerkeys.ErasureFence(owner)
	if err := cache.Set(t.Context(), fence, "1", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cache.Del(t.Context(), fence, keys.session, keys.caller)
		cache.ZRem(t.Context(), keys.capacityPrefix+state.Issuer, keys.digest)
	}()
	b.session = a.session
	b.post("ping", "fenced", map[string]any{}, false, "", 404).Body.Close()
	b.session = ""
	b.post("initialize", "fenced-init", interopInit(), false, "", 403).Body.Close()
	if err := cache.Del(t.Context(), fence).Err(); err != nil {
		t.Fatal(err)
	}
	if err := cache.PExpireAt(t.Context(), keys.session, time.Now().Add(-time.Second)).Err(); err != nil {
		t.Fatal(err)
	}
	b.session = a.session
	b.post("ping", "expired", map[string]any{}, false, "", 404).Body.Close()
}

func TestMCPValkeyCallerLimitAcrossReplicas(t *testing.T) {
	addr := edgeTestValkey(t)
	a := redis.NewClient(&redis.Options{Addr: addr})
	defer a.Close()
	b := redis.NewClient(&redis.Options{Addr: addr})
	defer b.Close()
	ctx := t.Context()
	peers := []valkeyMCPSessions{newValkeyMCPSessions(a), newValkeyMCPSessions(b)}
	owner := api.Scope{TenantID: "mcp-limit", UserID: newUUID()}
	caller := interop.Caller{Owner: owner, AgentID: api.DefaultAgentID, Protocol: "mcp"}
	admit := func(i int) (mcp.SessionRef, error) {
		ref := mcp.SessionRef{Owner: owner, Key: caller.Key(), ID: sha256.Sum256([]byte(newUUID()))}
		return ref, peers[i%2].Create(ctx, ref, mcp.Session{Key: ref.Key, Expires: time.Now().Add(mcp.SessionTTL)})
	}
	var refs []mcp.SessionRef
	defer func() {
		for _, ref := range refs {
			peers[0].Delete(ctx, ref)
		}
	}()
	for i := range mcp.MaxPerCaller {
		ref, err := admit(i)
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, ref)
	}
	if _, err := admit(0); !errors.Is(err, api.ErrQuotaExceeded) {
		t.Fatalf("expected shared caller cap, got %v", err)
	}
	if err := peers[1].Delete(ctx, refs[0]); err != nil {
		t.Fatal(err)
	}
	ref, err := admit(0)
	if err != nil {
		t.Fatal("released capacity not available", err)
	}
	refs[0] = ref
}

func TestMCPValkeyConcurrentUpdateAndDelete(t *testing.T) {
	addr := edgeTestValkey(t)
	cache := redis.NewClient(&redis.Options{Addr: addr})
	defer cache.Close()
	a, b := newValkeyMCPSessions(cache), newValkeyMCPSessions(cache)
	ctx := t.Context()
	owner := api.Scope{TenantID: "mcp-mutation", UserID: newUUID()}
	ref := mcp.SessionRef{Owner: owner, Key: (interop.Caller{Owner: owner, AgentID: api.DefaultAgentID, Protocol: "mcp"}).Key(), ID: sha256.Sum256([]byte(newUUID()))}
	if err := a.Create(ctx, ref, mcp.Session{Key: ref.Key, Expires: time.Now().Add(mcp.SessionTTL)}); err != nil {
		t.Fatal(err)
	}
	defer a.Delete(ctx, ref)
	for _, remove := range []bool{false, true} {
		read, resume := make(chan struct{}), make(chan struct{})
		result := make(chan error, 1)
		go func() {
			first := true
			result <- a.Update(ctx, ref, func(s *mcp.Session) error {
				if first {
					first = false
					close(read)
					<-resume
				}
				s.Level = 4
				return nil
			})
		}()
		select {
		case <-read:
		case err := <-result:
			t.Fatalf("update failed before reading the session: %v", err)
		}
		var err error
		if remove {
			err = b.Delete(ctx, ref)
		} else {
			err = b.Update(ctx, ref, func(s *mcp.Session) error { s.Ready = true; return nil })
		}
		close(resume)
		updated := <-result
		if err != nil {
			t.Fatal(err)
		}
		if remove {
			if !errors.Is(updated, mcp.ErrSessionNotFound) {
				t.Fatal("stale update resurrected a deleted session", updated)
			}
		} else {
			if updated != nil {
				t.Fatal(updated)
			}
			err = b.Update(ctx, ref, func(s *mcp.Session) error {
				if !s.Ready || s.Level != 4 {
					t.Error("concurrent handshake or logging change was lost")
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
}
