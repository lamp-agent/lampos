package gateway

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/rewind"
	"github.com/lamp-agent/lampos/api/skillbundle"
	host "github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills/bundler"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestComputerControlDuringPendingTimeline(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "timeline-control", UserID: "u"}
	repo := store.NewMemory()
	s := &service{repo: repo, agents: repo.AgentRegistry()}
	sess := openComputerFixtureSession(t, s, owner, []string{"expose_port"})
	sibling, err := repo.ForkSession(ctx, owner, sess.ID, newUUID(), 0)
	if err != nil {
		t.Fatal(err)
	}
	q := rewind.Request{SessionID: sess.ID, Kind: rewind.Rewind, Mode: rewind.ConversationOnly, OperationID: "metadata"}
	if _, err := repo.BeginTimeline(ctx, owner, q); err != nil {
		t.Fatal(err)
	}
	for _, scope := range []string{"computer:personal:desktop", wire.PreviewScope, wire.ResetComputerScope} {
		_, err := s.computerControlSession(ctx, controlRequest{Owner: owner, ID: sess.ID, ControlScope: scope})
		if !errors.Is(err, api.ErrConflict) {
			t.Fatalf("scope %q bypassed the session fence: %v", scope, err)
		}
	}
	// A scoped release can drain the old desktop lease while file or timeline
	// operations wait. It cannot acquire a new view or takeover.
	if _, err := s.computerControlSession(ctx, controlRequest{Owner: owner, ID: sess.ID, ControlScope: wire.ReleaseDesktopScope}); err != nil {
		t.Fatal("could not drain the existing desktop", err)
	}
	if _, err := s.computerControlSession(ctx, controlRequest{Owner: owner, ID: sibling.ID, ControlScope: wire.PreviewScope}); err != nil {
		t.Fatal("a conversation-only operation blocked an independent workspace", err)
	}
}

func TestSignedDesktopFollowsCurrentAgentForExistingSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	const agent = "workspace-helper"
	const key = "alice-key"
	repo := store.NewMemory()
	catalog := repo.AgentRegistry()
	v := registry.Version{SystemPrompt: "Inspect the workspace.", SandboxPolicy: registry.PersonalComputer}
	if _, err := catalog.Create(ctx, owner, registry.Definition{ID: agent, Visibility: registry.Private, Archetype: registry.Companion}, v); err != nil {
		t.Fatal(err)
	}
	session, err := repo.OpenAgentSession(ctx, owner, agent, "")
	if err != nil {
		t.Fatal(err)
	}
	s := &service{repo: repo, agents: catalog, access: &access{
		keys:       []credentials{{owner: owner, digest: sha256.Sum256([]byte(key))}},
		signingKey: []byte(strings.Repeat("k", 32)),
	}}
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	driver := &handsDriver{bundles: skillbundle.NewMemory()}
	computer, err := host.New(ctx, host.Config{HostID: "signed-desktop", Workers: 1, BundleSource: driver.bundles}, driver)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(computer.Close)
	back, err := computer.SignedHandler(keys[identity.Computerd], s.checkLease)
	if err != nil {
		t.Fatal(err)
	}
	internal := httptest.NewServer(back)
	defer internal.Close()
	s.hands, err = newHands(HandsConfig{URL: internal.URL}, func(string) string { return "" }, internal.Client(), true)
	if err != nil {
		t.Fatal(err)
	}
	s.hands.enableIdentity(keys[identity.Gateway], nil)
	mux := http.NewServeMux()
	s.mountHands(mux)
	front := httptest.NewServer(mux)
	defer front.Close()
	scope, _ := wire.DesktopPermission("view")
	oldContext, err := s.userComputerContext(ctx, owner, session.ID, scope)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := "/v1/me/computer/view?session_id=" + session.ID
	getView := func(wantRevision int) (string, []string) {
		t.Helper()
		response := requestAPI(t, mux, "POST", endpoint, key, "", "", 200)
		var lease struct {
			URL          string   `json:"url"`
			LeaseID      string   `json:"lease_id"`
			Subprotocols []string `json:"subprotocols"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &lease); err != nil {
			t.Fatal(err)
		}
		ticket, ok := s.access.verifyDesktopTicket(lease.Subprotocols, lease.LeaseID, time.Now())
		if !ok || ticket.SessionID != session.ID || ticket.Owner != owner || ticket.AgentID != agent || ticket.AgentVersion != wantRevision {
			t.Fatalf("incorrect signed desktop binding at revision %d", wantRevision)
		}
		return "ws" + strings.TrimPrefix(front.URL, "http") + lease.URL, lease.Subprotocols
	}
	url, protocols := getView(1)
	dial := &websocket.DialOptions{Subprotocols: protocols}
	reject := func(url string) {
		t.Helper()
		c, resp, err := websocket.Dial(ctx, url, dial)
		if c != nil {
			c.CloseNow()
		}
		if resp != nil && resp.Body != nil {
			defer resp.Body.Close()
		}
		if err == nil || resp == nil || resp.StatusCode != http.StatusForbidden {
			t.Fatalf("stream admission should be forbidden, got %v", err)
		}
	}
	reject(url + "?session_id=other-session")
	c, _, err := websocket.Dial(ctx, url, dial)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	if err := c.Write(ctx, websocket.MessageBinary, []byte("before publication")); err != nil {
		t.Fatal(err)
	}
	if _, data, err := c.Read(ctx); err != nil || string(data) != "before publication" {
		t.Fatal("signed desktop stream", err)
	}
	v.SystemPrompt = "Inspect the current workspace."
	if _, err := catalog.Publish(ctx, owner, agent, v, 1); err != nil {
		t.Fatal(err)
	}
	reject(url)
	if _, err := s.hands.desktop(oldContext, owner, wire.DesktopRequest{Action: "view"}); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("computerd accepted a stale passport, got %v", err)
	}
	_ = c.Write(ctx, websocket.MessageBinary, []byte("after publication"))
	if _, _, err := c.Read(ctx); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("established stream continued after republication", err)
	}
	getView(2)
	v.SandboxPolicy = registry.NoSandbox
	if _, err := catalog.Publish(ctx, owner, agent, v, 2); err != nil {
		t.Fatal(err)
	}
	requestAPI(t, mux, "POST", endpoint, key, "", "", http.StatusForbidden)
}

func TestSignedHandsAdapterRequiresMatchingAuthority(t *testing.T) {
	checkSignedHandsAdapter(t, false)
}

// The deployed Linux gateway uses the system trust store and supplies no TLS
// client certificate. A fresh process ensures x509 loads this fixture root
// before any other test initializes its cached system roots.
func TestSignedHandsAdapterWithControllerTLS(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("SSL_CERT_FILE selects the system trust store on Linux")
	}
	const child = "LAMP_GATEWAY_TEST_SYSTEM_CERTS"
	if os.Getenv(child) == "1" {
		checkSignedHandsAdapter(t, true)
		return
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), executable, "-test.run=^TestSignedHandsAdapterWithControllerTLS$")
	cmd.Env = append(os.Environ(), child+"=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("gateway system trust: %v\n%s", err, out)
	}
}

func checkSignedHandsAdapter(t *testing.T, systemTrust bool) {
	t.Helper()
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	bundles := skillbundle.NewMemory()
	clock, err := bundler.Build(ctx, "clock", map[string]string{
		"SKILL.md":         "---\nname: clock\ndescription: Test clock\n---\nRun the clock check.",
		"scripts/check.py": "print(1)\n",
	})
	if err != nil {
		t.Fatal(err)
	}
	key, err := skillbundle.ObjectKey(clock.Digest)
	if err != nil {
		t.Fatal(err)
	}
	if err := bundles.Put(ctx, key, skillbundle.MediaType, clock.Data); err != nil {
		t.Fatal(err)
	}
	s, err := host.New(ctx, host.Config{HostID: "test", BundleSource: bundles}, host.NewMock())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	check := func(ctx context.Context, o api.Scope, act identity.Actor) error {
		if identity.ManualControlScope(ctx) == "computer:personal:wake" && o == owner && act.SessionID == "primary" && act.AgentID == api.DefaultAgentID && act.AgentVersion == 1 && act.RunID == "" && act.LeaseEpoch == 0 {
			return nil
		}
		runID, sessionID, epoch := act.RunID, act.SessionID, act.LeaseEpoch
		if o != owner || runID != "run" || sessionID != "primary" || epoch != 1 {
			return api.ErrForbidden
		}
		return nil
	}
	handler, err := s.SignedHandler(keys[identity.Computerd], check)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(handler)
	var transport *http.Client
	if systemTrust {
		server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.TLS == nil || len(r.TLS.PeerCertificates) != 0 {
				t.Error("expected TLS without a gateway client certificate")
				w.WriteHeader(http.StatusForbidden)
				return
			}
			handler.ServeHTTP(w, r)
		})
		server.TLS = &tls.Config{MinVersion: tls.VersionTLS12, ClientAuth: tls.VerifyClientCertIfGiven}
		server.StartTLS()
		rootDir := t.TempDir()
		rootFile := filepath.Join(rootDir, "controller-ca.pem")
		if err := os.WriteFile(rootFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("SSL_CERT_FILE", rootFile)
		t.Setenv("SSL_CERT_DIR", rootDir)
	} else {
		server.Start()
		transport = server.Client()
	}
	defer server.Close()
	h, err := newHands(HandsConfig{URL: server.URL}, func(string) string { return "" }, transport, true)
	if err != nil {
		t.Fatal(err)
	}
	h.enableIdentity(keys[identity.Gateway], keys[identity.Runtime])
	manual := context.WithValue(defaultHandsSession(ctx, owner, "primary"), manualControlKey{}, manualControl{owner: owner, session: "primary", scope: "computer:personal:wake"})
	result, err := h.desktop(manual, owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "start"})
	if err != nil || result.State != host.Running {
		t.Fatal(result.State, err)
	}
	if _, err := h.desktop(manual, owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "exec", Command: "date"}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	if _, err := h.desktop(ctx, owner, wire.DesktopRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, Action: "start"}); err == nil {
		t.Fatal("accepted unbound request")
	}
	scopes := []string{"computer:ephemeral:exec", "tool:run_skill_script", "skill:clock", wire.SkillBundlePermission(wire.WorkerLane, "clock", clock.Digest)}
	grant, err := identity.AgentRootGrant(owner, "dot", "primary", api.DefaultAgentID, 1, scopes, 1)
	if err != nil {
		t.Fatal(err)
	}
	agent, stop, err := keys[identity.Runtime].BindAgentPassport(ctx, grant, identity.DelegationSpec{
		AgentID: api.DefaultAgentID, AgentVersion: 1, DotID: "dot", SessionID: "primary", RunID: "run", LeaseEpoch: 1, Scopes: scopes,
	}, func(c context.Context, o api.Scope, act identity.Actor) error {
		return check(c, o, act)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	c, err := h.forOwner(owner)
	if err != nil {
		t.Fatal(err)
	}
	req := wire.StartJobRequest{OperationID: "op", SessionID: "primary", Run: wire.RunRequest{
		AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: "primary", SessionKind: "PRIMARY_DOT",
		Skill: "clock", Path: "scripts/check.py", BundleDigest: clock.Digest, Lane: wire.WorkerLane,
	}}
	receipt, err := c.AttachOrStartJob(agent, owner, req)
	if err != nil || receipt.ID == "" || receipt.BundleDigest != clock.Digest || receipt.SourceHash != wire.BundleScriptFingerprint(clock.Digest, req.Run.Path) {
		t.Fatal(receipt, err)
	}
	if _, err := c.GetJob(agent, owner, wire.GetJobRequest{SessionID: "other", JobID: receipt.ID}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	if _, err := c.GetJob(agent, owner, wire.GetJobRequest{SessionID: "primary", JobID: receipt.ID}); err != nil {
		t.Fatal(err)
	}
	narrowed, stopNarrowed, err := keys[identity.Runtime].BindAgentPassport(ctx, grant, identity.DelegationSpec{
		AgentID: api.DefaultAgentID, AgentVersion: 1, DotID: "dot", SessionID: "primary", RunID: "run", LeaseEpoch: 1, Scopes: []string{"computer:ephemeral:exec", "tool:run_skill_script"},
	}, func(c context.Context, o api.Scope, act identity.Actor) error {
		return check(c, o, act)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stopNarrowed()
	if _, err := c.GetJob(narrowed, owner, wire.GetJobRequest{SessionID: "primary", JobID: receipt.ID}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
}
