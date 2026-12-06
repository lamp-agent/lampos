package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/computer/guestd"
	host "github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestPreviewControlRequiresCurrentToolGrant(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "studio", UserID: "reviewer"}
	db := store.NewMemory()
	s := &service{repo: db, agents: db.AgentRegistry()}
	room := openComputerFixtureSession(t, s, owner, []string{"expose_port"})
	request := controlRequest{Owner: owner, ID: room.ID, ControlScope: wire.PreviewScope}
	if _, err := s.computerControlSession(ctx, request); err != nil {
		t.Fatal(err)
	}
	source, err := db.AppendEvent(ctx, harness.SessionEvent{ID: newUUID(), Owner: owner, SessionID: room.ID, DotID: room.DotID, Role: api.User, Modality: api.Text, Text: "Review the workspace"}, room.LastSeq)
	if err != nil {
		t.Fatal(err)
	}
	room.LastSeq = source.Seq
	for _, tc := range []struct {
		ceiling string
		allowed bool
	}{
		{`{"computer_access":true,"tool_names":[]}`, false},
		{`{"computer_access":true,"tool_names":["expose_port"]}`, true},
	} {
		child, err := harness.Spawn(room, source, newUUID())
		if err != nil {
			t.Fatal(err)
		}
		child.DelegationCeiling = tc.ceiling
		if err = db.CreateTask(ctx, child); err != nil {
			t.Fatal(err)
		}
		_, err = s.computerControlSession(ctx, controlRequest{Owner: owner, ID: child.ID, ControlScope: wire.PreviewScope})
		if (err == nil) != tc.allowed {
			t.Fatalf("delegated preview grant %s: %v", tc.ceiling, err)
		}
	}
	s.config.Profiles.Primary.Tools = []string{}
	if _, err := s.computerControlSession(ctx, request); err == nil {
		t.Fatal("preview admitted after deployment removed tool")
	}
	s.config.Profiles.Primary.Tools = nil
	version := registry.Version{SystemPrompt: "Inspect files", SandboxPolicy: registry.PersonalComputer}
	if _, err := s.agents.Publish(ctx, owner, room.AgentID, version, room.AgentVersion); err != nil {
		t.Fatal(err)
	}
	if _, err := s.computerControlSession(ctx, request); err == nil {
		t.Fatal("preview admitted on computer without expose_port")
	}
	request.ControlScope = "computer:personal:desktop"
	if _, err := s.computerControlSession(ctx, request); err != nil {
		t.Fatal("desktop control:", err)
	}
}

func TestSplitPreviewRechecksBusinessRunParticipant(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	owner := api.Scope{TenantID: "app.studio", UserID: "group-owner"}
	internal := strings.Repeat("i", 32)
	back := &service{roles: Roles{Harness: true}, repo: db, agents: db.AgentRegistry(), runs: db, internalToken: internal}
	session := openComputerFixtureSession(t, back, owner, []string{"expose_port"})
	back.tenantApps = &tenantAppRegistry{apps: map[string]tenantApp{"studio": {appPolicy: appPolicy{ID: "studio", Allowed: []string{session.AgentID}}, settings: TenantAppConfig{Status: "ACTIVE"}}}}
	mux := http.NewServeMux()
	back.mountBrain(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	brain, err := newBrainClient(server.URL, internal)
	if err != nil {
		t.Fatal(err)
	}
	defer brain.client.CloseIdleConnections()
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	front := &service{roles: Roles{Gateway: true}, brain: brain, access: &access{userAuthority: keys[identity.Gateway]}, hands: &handsAdapter{signed: true, gatewaySigner: keys[identity.Gateway]}}
	front.config.Storage.Driver = "memory"
	if err = front.initPreview(); err != nil {
		t.Fatal(err)
	}
	trigger := store.ExternalMessage{Owner: owner, AppID: "studio", AgentID: session.AgentID, ExternalSessionKey: "project", ExternalMessageID: "design", UpsertSession: true, Topology: "GROUP", DeliveryMode: store.TriggerRun, Text: "Show the document", Participant: api.Participant{ActorID: "alice", DisplayName: "Alice", ActorType: "HUMAN"}}
	room, err := db.Ingress(ctx, trigger)
	if err != nil {
		t.Fatal(err)
	}
	trigger.ExternalMessageID, trigger.DeliveryMode, trigger.Participant.ActorID, trigger.Participant.DisplayName = "discussion", store.IngestOnly, "bob", "Bob"
	if _, err = db.Ingress(ctx, trigger); err != nil {
		t.Fatal(err)
	}
	claim, err := db.ClaimRun(ctx, "work", time.Minute)
	if err != nil || claim == nil || claim.ID != room.RunID {
		t.Fatal("claim", err)
	}
	descriptor, err := json.Marshal(map[string]any{"sandbox_id": wire.OwnerKey(owner), "agent_id": session.AgentID, "agent_version": session.AgentVersion, "port": 5173, "visibility": "private"})
	if err != nil {
		t.Fatal(err)
	}
	if err = db.AppendRunEvent(ctx, *claim, store.RunEvent{Type: "agent.preview.ready", Data: descriptor}); err != nil {
		t.Fatal(err)
	}
	events, err := db.ListRunEvents(ctx, owner, room.SessionID, 0, 32)
	if err != nil || len(events) == 0 {
		t.Fatal("events", err)
	}
	open := func(actor, kind string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequestWithContext(context.WithValue(ctx, appContextKey{}, appPrincipal{Actor: actor, ActorType: kind, Owner: owner}), "POST", "/", nil)
		r.SetPathValue("session_id", room.SessionID)
		r.SetPathValue("run_id", room.RunID)
		r.SetPathValue("preview_id", fmt.Sprint(events[len(events)-1].Seq))
		result := httptest.NewRecorder()
		front.openPreview(result, r, owner)
		return result
	}
	for _, actor := range [][2]string{{"bob", "HUMAN"}, {"alice", "AGENT"}} {
		if res := open(actor[0], actor[1]); res.Code != 403 {
			t.Fatalf("admitted %v: %d", actor, res.Code)
		}
	}
	res := open("alice", "")
	if res.Code != 200 {
		t.Fatalf("issuer: %d %s", res.Code, res.Body.String())
	}
	var openReply struct{ URL string }
	if err = json.Unmarshal(res.Body.Bytes(), &openReply); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(openReply.URL)
	if err != nil {
		t.Fatal(err)
	}
	label, _, _ := strings.Cut(u.Hostname(), ".")
	token, err := front.preview.Tickets.Get(ctx, label)
	if err != nil {
		t.Fatal(err)
	}
	c, err := keys[identity.Gateway].VerifyPreview(token, front.preview.Base.String())
	if err != nil || c.ActorID != "alice" || c.ActorType != "HUMAN" || c.PreviewRunID != room.RunID {
		t.Fatal("ticket source", err)
	}
	if _, err = front.previewContext(ctx, c); err != nil {
		t.Fatal("split preview redemption", err)
	}
	for _, v := range []struct{ id, kind string }{{"bob", "HUMAN"}, {"alice", "AGENT"}} {
		other := c
		other.ActorID, other.ActorType = v.id, v.kind
		if _, err := front.previewContext(ctx, other); err == nil {
			t.Fatalf("redeemed with wrong principal %v", v)
		}
	}
	// A later policy check has no originating browser headers.
	back.config.Profiles.Worker.Tools = []string{}
	if _, err := front.previewContext(ctx, c); err == nil {
		t.Fatal("ticket survived deployment grant removal")
	}
}

type localPortDriver struct {
	*host.Mock
	guest *guestd.Client
}

func (d localPortDriver) PreviewPorts(ctx context.Context, _ host.Resource, port int) ([]int, error) {
	return d.guest.PreviewPorts(ctx, port)
}
func (d localPortDriver) ProxyLocalPort(ctx context.Context, _ host.Resource, port int) (io.ReadWriteCloser, error) {
	return d.guest.ProxyLocalPort(ctx, port)
}

func TestGatewayLivePortPreviewHTTPWebSocketAndIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	asset := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Cookie") != "" || r.Header.Get("Authorization") != "" || r.Header.Get("X-Lamp-App-Key") != "" {
			t.Error("guest received credentials")
		}
		switch r.URL.Path {
		case "/hmr":
			c, e := websocket.Accept(w, r, nil)
			if e != nil {
				return
			}
			defer c.CloseNow()
			for {
				kind, b, e := c.Read(ctx)
				if e != nil || c.Write(ctx, kind, b) != nil {
					return
				}
			}
		case "/asset.js":
			w.Header().Set("Set-Cookie", "overwritten=1; Domain=localhost")
			w.Header().Set("Content-Type", "application/javascript")
			fmt.Fprint(w, "export default 42")
		case "/redirect":
			http.Redirect(w, r, "https://other.invalid/", 302)
		case "/local-redirect":
			w.Header().Set("Location", "http://"+r.Host+"//other.invalid/asset")
			w.WriteHeader(http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer asset.Close()
	port := asset.Listener.Addr().(*net.TCPAddr).Port
	dir := t.TempDir()
	token := strings.Repeat("p", 40)
	guest, e := guestd.New(ctx, guestd.Config{InstanceID: "preview-e2e", Token: token, Workspace: filepath.Join(dir, "work"), StateDir: filepath.Join(dir, "state")})
	if e != nil {
		t.Fatal(e)
	}
	defer guest.Close()
	gl, e := net.Listen("tcp4", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer gl.Close()
	go guest.Serve(gl)
	gc, e := guestd.NewClient("preview-e2e", token, func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp4", gl.Addr().String())
	})
	if e != nil {
		t.Fatal(e)
	}
	defer gc.Close()
	var offset atomic.Int64
	signing, e := identity.NewDevelopmentAuthoritiesWithClock(func() time.Time { return time.Now().Add(time.Duration(offset.Load())) })
	if e != nil {
		t.Fatal(e)
	}
	db := store.NewMemory()
	s := &service{roles: Roles{Gateway: true, Harness: true}, repo: db, agents: db.AgentRegistry(), runs: db, access: &access{userAuthority: signing[identity.Gateway]}}
	s.config.Storage.Driver = "memory"
	node, e := host.New(ctx, host.Config{HostID: "preview", Workers: 1, BundleSource: skillbundle.NewMemory()}, localPortDriver{host.NewMock(), gc})
	if e != nil {
		t.Fatal(e)
	}
	defer node.Close()
	ph, e := node.SignedHandler(signing[identity.Computerd], s.checkLease)
	if e != nil {
		t.Fatal(e)
	}
	ns := httptest.NewServer(ph)
	defer ns.Close()
	s.hands, e = newHands(HandsConfig{URL: ns.URL}, func(string) string { return "" }, nil, true)
	if e != nil {
		t.Fatal(e)
	}
	s.hands.enableIdentity(signing[identity.Gateway], signing[identity.Runtime])
	if e = s.initPreview(); e != nil {
		t.Fatal(e)
	}
	owner := api.Scope{TenantID: "preview", UserID: "artist"}
	session := openComputerFixtureSession(t, s, owner, []string{"expose_port"})
	run, e := s.runs.CreateRun(ctx, store.Run{Owner: owner, SessionID: session.ID, Input: json.RawMessage("{}")})
	if e != nil {
		t.Fatal(e)
	}
	claim, e := s.runs.ClaimRun(ctx, "worker", time.Minute)
	if e != nil || claim == nil {
		t.Fatal("claim", e)
	}
	descriptor, _ := json.Marshal(map[string]any{"sandbox_id": wire.OwnerKey(owner), "agent_id": session.AgentID, "agent_version": session.AgentVersion, "port": port, "visibility": "private"})
	if e = s.runs.AppendRunEvent(ctx, *claim, store.RunEvent{Type: "agent.preview.ready", Data: descriptor}); e != nil {
		t.Fatal(e)
	}
	events, e := s.runs.ListRunEvents(ctx, owner, session.ID, 0, 30)
	if e != nil {
		t.Fatal(e)
	}
	path := fmt.Sprintf("/v1/agent-api/sessions/%s/runs/%s/previews/%d/open", session.ID, run.ID, events[len(events)-1].Seq)
	h := s.handler(func() bool { return true })
	gw := httptest.NewServer(h)
	defer gw.Close()
	bearer, e := signing[identity.Gateway].MintAccess(owner)
	if e != nil {
		t.Fatal(e)
	}
	rec := requestAPI(t, h, http.MethodPost, path, bearer, "", "", 200)
	var minted struct {
		URL string `json:"url"`
	}
	if json.Unmarshal(rec.Body.Bytes(), &minted) != nil || minted.URL == "" {
		t.Fatal("empty preview URL")
	}
	p, e := url.Parse(minted.URL)
	if e != nil {
		t.Fatal(e)
	}
	httpc := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", gw.Listener.Addr().String())
	}}}
	defer httpc.CloseIdleConnections()
	get := func(u string) *http.Response {
		t.Helper()
		req, _ := http.NewRequestWithContext(ctx, "GET", u, nil)
		req.Header.Set("Cookie", "private=secret")
		req.Header.Set("Authorization", "Bearer secret")
		req.Header.Set("X-Lamp-App-Key", "secret")
		r, e := httpc.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		return r
	}
	resp := get(minted.URL + "asset.js")
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || string(raw) != "export default 42" || resp.Header.Get("Set-Cookie") != "" || resp.Header.Get("Content-Security-Policy") == "" || resp.Header.Get("Permissions-Policy") == "" {
		t.Fatalf("asset %d %s", resp.StatusCode, raw)
	}
	ws, _, e := websocket.Dial(ctx, "ws://"+p.Host+"/hmr", &websocket.DialOptions{HTTPClient: httpc, HTTPHeader: http.Header{"Origin": []string{"http://" + p.Host}}})
	if e != nil {
		t.Fatal(e)
	}
	if e = ws.Write(ctx, websocket.MessageText, []byte("hot update")); e != nil {
		t.Fatal(e)
	}
	_, b, e := ws.Read(ctx)
	if e != nil || string(b) != "hot update" {
		t.Fatal("echo", e)
	}
	defer ws.CloseNow()
	for _, tc := range []struct {
		path   string
		header string
		value  string
		status int
	}{
		{"asset.js", "Origin", "https://foreign.example", 403},
		{"asset.js", "Service-Worker", "script", 403},
		{"redirect", "", "", 502},
		{"local-redirect", "", "", 502},
	} {
		req, _ := http.NewRequestWithContext(ctx, "GET", minted.URL+tc.path, nil)
		if tc.header != "" {
			req.Header.Set(tc.header, tc.value)
		}
		res, err := httpc.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != tc.status {
			t.Fatalf("preview policy %s: got %d", tc.path, res.StatusCode)
		}
	}
	for _, u := range []string{gw.URL + "/asset.js", "http://" + strings.Repeat("a", 52) + ".preview.localhost:8080/asset.js", minted.URL + "v1/system/Capabilities"} {
		r := get(u)
		r.Body.Close()
		if r.StatusCode != 404 {
			t.Fatalf("isolation expected 404: %d", r.StatusCode)
		}
	}
	foreign, _ := signing[identity.Gateway].MintAccess(api.Scope{TenantID: "other", UserID: "artist"})
	req := httptest.NewRequest("POST", path, nil)
	req.Header.Set("Authorization", "Bearer "+foreign)
	forbidden := httptest.NewRecorder()
	h.ServeHTTP(forbidden, req)
	if forbidden.Code == 200 {
		t.Fatal("cross owner minted")
	}
	_, e = s.agents.Publish(ctx, owner, session.AgentID, registry.Version{SystemPrompt: "Text only", SandboxPolicy: registry.NoSandbox}, session.AgentVersion)
	if e != nil {
		t.Fatal(e)
	}
	revoked := get(minted.URL + "asset.js")
	revoked.Body.Close()
	if revoked.StatusCode != 403 {
		t.Fatalf("revoked capability returned %d", revoked.StatusCode)
	}
	until, stop := context.WithTimeout(ctx, 9*time.Second)
	defer stop()
	_, _, err := ws.Read(until)
	if err == nil || until.Err() != nil {
		t.Fatal("established preview WebSocket did not close on revocation", err)
	}
	// An authentic credential expires even if the address record still exists.
	offset.Store(int64(2 * identity.PreviewLifetime))
	expired := get(minted.URL + "asset.js")
	expired.Body.Close()
	if expired.StatusCode != 404 {
		t.Fatalf("expired capability returned %d", expired.StatusCode)
	}
}
