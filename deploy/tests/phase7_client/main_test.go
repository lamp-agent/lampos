package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestAcceptanceLeaseChecksComputerdAndExactOwnerEpoch(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	f := fixture{lease: lease{AgentID: api.DefaultAgentID, AgentVersion: 1, Owner: api.Scope{TenantID: "fixture-tenant", UserID: "fixture-user"}, Session: "fixture-session", Run: "fixture-run", Epoch: 1}, auth: keys[identity.Runtime]}
	s := httptest.NewServer(f.leaseHandler())
	defer s.Close()
	check, err := hands.NewLeaseChecker(s.URL, keys[identity.Computerd])
	if err != nil {
		t.Fatal(err)
	}
	if err = check(t.Context(), f.Owner, identity.Actor{RunID: f.Run, SessionID: f.Session, LeaseEpoch: 1, AgentID: f.AgentID, AgentVersion: f.AgentVersion}); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*lease){func(l *lease) { l.Owner.TenantID += "x" }, func(l *lease) { l.Owner.UserID += "x" }, func(l *lease) { l.Session += "x" }, func(l *lease) { l.Run += "x" }, func(l *lease) { l.Epoch++ }} {
		q := f.lease
		mutate(&q)
		if err = check(t.Context(), q.Owner, identity.Actor{RunID: q.Run, SessionID: q.Session, LeaseEpoch: q.Epoch, AgentID: q.AgentID, AgentVersion: q.AgentVersion}); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("changed binding accepted: %v", err)
		}
	}
	body, err := json.Marshal(f.lease)
	if err != nil {
		t.Fatal(err)
	}
	wrongRole, err := keys[identity.Gateway].MintWorkload(identity.Runtime)
	if err != nil {
		t.Fatal(err)
	}
	for _, tok := range []string{"", wrongRole} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, s.URL+"/internal/lamp/runtime/v1/CheckLease", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		res, err := s.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = res.Body.Close()
		if res.StatusCode != http.StatusUnauthorized {
			t.Fatalf("unexpected unauthenticated/incorrect role status %d", res.StatusCode)
		}
	}
}
