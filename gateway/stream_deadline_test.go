package gateway

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestBusinessStreamsKeepDeadlineAfterClockRollback(t *testing.T) {
	// Issue a normal five-minute credential with two seconds of validity
	// left at admission. Keep the issuer clock independent of host wall time.
	const remaining = 2 * time.Second
	epoch := time.Date(2040, 1, 1, 0, 0, 0, 0, time.UTC)
	var offset atomic.Int64
	authorities, err := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time {
		return epoch.Add(time.Duration(offset.Load()))
	})
	if err != nil {
		t.Fatal(err)
	}
	auth := authorities[identity.Gateway]
	offset.Store(int64(remaining - identity.AppServiceTTL))
	token, err := auth.MintAppService("shop", "account", "alice", "HUMAN")
	if err != nil {
		t.Fatal(err)
	}
	offset.Store(0)

	repo := store.NewMemory()
	s := &service{roles: Roles{Gateway: true, Harness: true}, repo: repo, runs: repo, access: &access{userAuthority: auth}}
	s.config.TenantApps = []TenantAppConfig{{ID: "shop", Name: "Shop", APIKeyEnv: "SHOP", Allowed: []string{"dot-default"}}}
	if err := s.initTenantApps(t.Context(), func(string) string { return newUUID() }); err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "app.shop", UserID: "account"}
	rec, err := repo.Ingress(t.Context(), store.ExternalMessage{
		Owner: owner, AppID: "shop", AgentID: "dot-default", ExternalSessionKey: "room",
		ExternalMessageID: "first", UpsertSession: true, Text: "hello",
		Participant: api.Participant{ActorID: "alice", DisplayName: "Alice", ActorType: "HUMAN"},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(s.handler(func() bool { return true }))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	type closedStream struct {
		name string
		tail string
		err  error
	}
	closed := make(chan closedStream, 2)
	for _, target := range []struct{ name, path, opening string }{
		{"session", "/sessions/" + rec.SessionID + "/stream", ": connected"},
		{"mission", "/mission-control/stream", "event: mission.snapshot"},
	} {
		r, err := http.NewRequestWithContext(ctx, "GET", srv.URL+agentAPIPrefix+target.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Authorization", "Bearer "+token)
		res, err := srv.Client().Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			t.Fatalf("opening %s: HTTP %d", target.name, res.StatusCode)
		}
		reader := bufio.NewReader(res.Body)
		var first strings.Builder
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				t.Fatalf("opening %s: %v", target.name, err)
			}
			if line == "\n" {
				break
			}
			first.WriteString(line)
		}
		if !strings.Contains(first.String(), target.opening) {
			t.Fatalf("missing opening frame on %s", target.name)
		}
		go func(name string) {
			tail, err := io.ReadAll(reader)
			closed <- closedStream{name, string(tail), err}
		}(target.name)
	}

	offset.Store(int64(-24 * time.Second))
	select {
	case early := <-closed:
		t.Fatalf("%s closed before its admitted lifetime elapsed: %v", early.name, early.err)
	case <-time.After(500 * time.Millisecond):
	}
	time.Sleep(remaining - 500*time.Millisecond + 100*time.Millisecond)
	if _, err := auth.VerifyAppService(token); err != nil {
		t.Fatal("the rolled-back wall clock should still consider the token valid", err)
	}
	if _, err := repo.CancelTurn(t.Context(), owner, rec.RunID, false); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		result := <-closed
		if result.err != nil {
			t.Errorf("%s did not close at the admitted deadline: %v", result.name, result.err)
		}
		if strings.Contains(result.tail, string(store.RunCanceled)) {
			t.Errorf("%s sent the cancellation committed after expiry", result.name)
		}
	}
}
