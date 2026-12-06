package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	host "github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func evalTestSigners(t *testing.T) *identity.Authority {
	t.Helper()
	var keys []map[string]string
	for _, role := range []string{identity.Runtime, identity.Computerd} {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		kid := "trial-" + role
		keys = append(keys, map[string]string{"kty": "OKP", "crv": "Ed25519", "kid": kid, "iss": "spiffe://lamp/svc/" + role, "x": base64.RawURLEncoding.EncodeToString(pub)})
		prefix := "LAMP_" + strings.ToUpper(role)
		t.Setenv(prefix+"_KEY_ID", kid)
		t.Setenv(prefix+"_ED25519_SEED", base64.RawURLEncoding.EncodeToString(priv.Seed()))
	}
	data, err := json.Marshal(map[string]any{"keys": keys})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "jwks.json")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_IDENTITY_JWKS", "")
	t.Setenv("LAMP_IDENTITY_JWKS_FILE", path)
	authority, err := identity.LoadAuthority(identity.Computerd)
	if err != nil {
		t.Fatal(err)
	}
	return authority
}

func evalTestLeaseAddress(t *testing.T) string {
	t.Helper()
	// The external computer host needs the same fixed callback address as a
	// deployed computerd. Reserve an ephemeral loopback port before binding.
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"TLS_CERT", "TLS_KEY", "IDLE_TTL", "TRIAL_TTL"} {
		t.Setenv("LAMP_EVAL_HANDS_"+key, "")
	}
	t.Setenv("LAMP_EVAL_HANDS_LEASE_LISTEN", addr)
	t.Setenv("LAMP_EVAL_HANDS_MODE", "signed")
	t.Setenv("LAMP_EVAL_HANDS_TOKEN", "")
	return addr
}

func TestOSWorldCLISignedHandsChecksLiveTrialLeaseUntilGradingFinishes(t *testing.T) {
	verifySignedOSWorldCandidate(t, host.NewMock())
}

func TestDockerOSWorldSignedCandidate(t *testing.T) {
	if os.Getenv("LAMP_TEST_HANDS_DOCKER") != "1" {
		t.Skip("requires real worker and desktop images")
	}
	driver, err := host.NewDocker(host.DockerConfig{WorkerImage: os.Getenv("LAMP_TEST_HANDS_WORKER_IMAGE"), DesktopImage: os.Getenv("LAMP_TEST_HANDS_DESKTOP_IMAGE")})
	if err != nil {
		t.Fatal(err)
	}
	verifySignedOSWorldCandidate(t, driver)
}

func verifySignedOSWorldCandidate(t *testing.T, driver host.Driver) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	const agent = "computer-operator"
	revision := builtinTestRevision(t, agent)
	authority := evalTestSigners(t)
	addr := evalTestLeaseAddress(t)
	check, err := host.NewLeaseChecker("http://"+addr, authority)
	if err != nil {
		t.Fatal(err)
	}
	type lease struct {
		owner        api.Scope
		run, session string
		epoch        uint64
	}
	var mu sync.Mutex
	observed := map[lease]int{}
	verify := func(ctx context.Context, owner api.Scope, actor identity.Actor) error {
		run, session, epoch := actor.RunID, actor.SessionID, actor.LeaseEpoch
		if actor.AgentID != "computer-operator" || actor.AgentVersion != revision {
			return api.ErrForbidden
		}
		if err := check(ctx, owner, actor); err != nil {
			return err
		}
		mu.Lock()
		observed[lease{owner, run, session, epoch}]++
		mu.Unlock()
		return nil
	}
	computer, err := host.New(ctx, host.Config{HostID: "signed-osworld", Workers: 2, MaxDesktops: 2, JobDir: t.TempDir(), EnableEval: true}, driver)
	if err != nil {
		t.Fatal(err)
	}
	defer computer.Close()
	handler, err := computer.SignedHandler(authority, verify)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	t.Setenv("LAMP_EVAL_HANDS_URL", server.URL)
	b, err := bindAgentSuite(ctx, "osworld", "", "", "hermetic", agent, revision)
	if err != nil {
		t.Fatal(err)
	}
	defer b.close()
	cases, err := b.loader.Load(ctx, "")
	if err != nil || len(cases) != 2 {
		t.Fatalf("expected the file and DOM exercises, got %d: %v", len(cases), err)
	}
	type trial struct {
		c      eval.Case
		result eval.EpisodeResult
		err    error
	}
	done := make(chan trial, len(cases))
	for _, c := range cases {
		go func() {
			result, err := b.driver.RunEpisode(ctx, eval.EpisodeRequest{AgentTarget: b.target, RunID: "same-matrix", Trial: 1, CaseID: c.ID, Input: c.Input})
			done <- trial{c, result, err}
		}()
	}
	var trials []trial
	for range cases {
		trials = append(trials, <-done)
	}
	var admitted []lease
	for _, x := range trials {
		if x.err != nil || x.result.Cleanup == nil {
			t.Fatalf("episode %s: %v", x.c.ID, x.err)
		}
		g, err := b.grader.GradeEpisode(ctx, x.c, x.result)
		if err != nil || !g.Passed {
			t.Fatalf("signed workspace verification for %s: %+v, %v", x.c.ID, g, err)
		}
		mu.Lock()
		var l lease
		n := 0
		for k, count := range observed {
			if k.owner == x.result.Owner && k.run == x.result.RunID && k.session == x.result.SessionID {
				l = k
				n += count
			}
		}
		mu.Unlock()
		if n < 3 || l.epoch == 0 || l.owner.Validate() != nil {
			t.Fatalf("setup/action/probe did not consult a bound live lease for %s", x.c.ID)
		}
		admitted = append(admitted, l)
	}
	left, right := admitted[0], admitted[1]
	if left.run == right.run || left.session == right.session {
		t.Fatal("two parallel episodes reused their resource identifiers")
	}
	for _, bad := range []identity.Actor{{AgentID: "another-agent", AgentVersion: revision}, {AgentID: agent, AgentVersion: revision + 1}, {}} {
		bad.RunID, bad.SessionID, bad.LeaseEpoch = left.run, left.session, left.epoch
		if err := check(ctx, left.owner, bad); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("invalid agent lease admitted: %v", err)
		}
	}
	for _, mismatch := range []lease{
		{left.owner, left.run, right.session, left.epoch},
		{api.Scope{TenantID: "foreign-test-tenant", UserID: left.owner.UserID}, left.run, left.session, left.epoch},
		{left.owner, left.run, left.session, left.epoch + 128},
	} {
		if err := check(ctx, mismatch.owner, identity.Actor{AgentID: agent, AgentVersion: revision, RunID: mismatch.run, SessionID: mismatch.session, LeaseEpoch: mismatch.epoch}); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("cross-trial, owner or epoch mismatch admitted: %v", err)
		}
	}
	for i, x := range trials {
		l := admitted[i]
		if err := x.result.Cleanup(ctx); err != nil {
			t.Fatal(err)
		}
		if err := check(ctx, l.owner, identity.Actor{AgentID: agent, AgentVersion: revision, RunID: l.run, SessionID: l.session, LeaseEpoch: l.epoch}); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("retired trial still admitted or callback went offline: %v", err)
		}
		if i == 0 {
			if err := check(ctx, right.owner, identity.Actor{AgentID: agent, AgentVersion: revision, RunID: right.run, SessionID: right.session, LeaseEpoch: right.epoch}); err != nil {
				t.Fatalf("unrelated workspace lost its lease during cleanup: %v", err)
			}
		}
	}
}

func TestOSWorldCLIRefusesIncompleteSignedHandsConfiguration(t *testing.T) {
	evalTestSigners(t)
	evalTestLeaseAddress(t)
	t.Setenv("LAMP_EVAL_HANDS_URL", "http://127.0.0.1:1")
	complete, err := bindSuite(t.Context(), "osworld", "", "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	complete.close()
	for _, missing := range []string{"LAMP_EVAL_HANDS_URL", "LAMP_EVAL_HANDS_LEASE_LISTEN", "LAMP_RUNTIME_ED25519_SEED"} {
		t.Run(missing, func(t *testing.T) {
			t.Setenv(missing, "")
			binding, err := bindSuite(t.Context(), "osworld", "", "", "hermetic")
			if err == nil {
				binding.close()
				t.Fatal("incomplete signed configuration selected a usable client")
			}
		})
	}
}
