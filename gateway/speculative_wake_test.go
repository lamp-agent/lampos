package gateway

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
	host "github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestSpeculativeWakeSignedRPCRechecksCurrentAgentWithoutRun(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "tenant", UserID: "workspace-owner"}
	db := store.NewMemory()
	start := time.Now()
	keys, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return start.Add(time.Since(start)) })
	if err != nil {
		t.Fatal(err)
	}
	s := &service{roles: Roles{Harness: true}, repo: db, agents: db.AgentRegistry(), runtimeAuthority: keys[identity.Runtime]}
	session := openComputerFixtureSession(t, s, owner, []string{"computer_terminal"})
	mux := http.NewServeMux()
	s.mountBrain(mux)
	var probes atomic.Int32
	brain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != brainPrefix+"CheckLease" {
			t.Errorf("unexpected wake verification route %s", r.URL.Path)
		}
		probes.Add(1)
		mux.ServeHTTP(w, r)
	}))
	defer brain.Close()
	check, err := host.NewLeaseChecker(brain.URL, keys[identity.Computerd])
	if err != nil {
		t.Fatal(err)
	}
	var pressure atomic.Bool
	computer, err := host.New(ctx, host.Config{HostID: "node", Workers: 1, BundleSource: skillbundle.NewMemory(), MemoryPressure: pressure.Load}, host.NewMock())
	if err != nil {
		t.Fatal(err)
	}
	defer computer.Close()
	handler, err := computer.SignedHandler(keys[identity.Computerd], check)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	s.hands, err = newHands(HandsConfig{Hosts: map[string]string{"node": server.URL}}, func(string) string { return "" }, server.Client(), true)
	if err != nil {
		t.Fatal(err)
	}
	s.hands.enableIdentity(nil, keys[identity.Runtime])
	pressure.Store(true)
	if accepted, err := s.wakeSpeculatively(ctx, session, 0); err != nil || accepted {
		t.Fatalf("memory pressure must shed cleanly: accepted=%v err=%v", accepted, err)
	}
	pressure.Store(false)
	if accepted, err := s.wakeSpeculatively(ctx, session, time.Second); err != nil || !accepted {
		t.Fatalf("authorized speculative wake: accepted=%v err=%v", accepted, err)
	}
	if probes.Load() != 2 {
		t.Fatalf("expected a current grant check per admission, got %d", probes.Load())
	}
	if runs, err := db.ListRuns(ctx, owner, session.ID, 10); err != nil || len(runs) != 0 {
		t.Fatal("wake created a run", err)
	}
	if history, err := db.History(ctx, owner, session.ID, 0, 10); err != nil || len(history) != 0 {
		t.Fatal("wake wrote session events", err)
	}
	for _, ttl := range []time.Duration{-1, time.Microsecond, wire.MaxSpeculativeHoldTTL + 1} {
		if ok, err := s.wakeSpeculatively(ctx, session, ttl); ok || !errors.Is(err, api.ErrInvalid) {
			t.Fatal("invalid hold", ttl, err)
		}
	}
	foreign := session
	foreign.Owner.TenantID = "another-tenant"
	if ok, err := s.wakeSpeculatively(ctx, foreign, time.Second); ok || !errors.Is(err, api.ErrForbidden) {
		t.Fatal("unowned session admitted", err)
	}
	if _, err := s.agents.Publish(ctx, owner, session.AgentID, registry.Version{SystemPrompt: "No computer", SandboxPolicy: registry.NoSandbox}, session.AgentVersion); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if ok, err := s.wakeSpeculatively(ctx, session, time.Second); ok || !errors.Is(err, api.ErrForbidden) {
			t.Fatal("stale version or withdrawn sandbox grant admitted", err)
		}
		session.AgentVersion++
	}
}
