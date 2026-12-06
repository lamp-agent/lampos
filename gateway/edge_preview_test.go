package gateway

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/edge/transport"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestEdgePreviewPeerHTTPWebSocketAndRevocation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	assetBody := strings.Repeat("paired workspace asset\n", 8192)
	asset := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Cookie") != "" || r.Header.Get("Authorization") != "" {
			t.Error("preview forwarded browser credentials")
		}
		if r.URL.Path == "/ws" {
			c, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer c.CloseNow()
			for {
				kind, msg, err := c.Read(ctx)
				if err != nil || c.Write(ctx, kind, msg) != nil {
					return
				}
			}
		}
		w.Header().Set("Set-Cookie", "device=private")
		io.WriteString(w, assetBody)
	}))
	defer asset.Close()
	port := asset.Listener.Addr().(*net.TCPAddr).Port
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "studio", UserID: "local-owner"}
	repo := store.NewMemory()
	newGateway := func(id string) *service {
		t.Helper()
		s := &service{roles: Roles{Gateway: true, Harness: true}, access: &access{userAuthority: keys[identity.Gateway]}, repo: repo, agents: repo.AgentRegistry(), runs: repo}
		s.config.Edge = EdgeConfig{Enabled: true, GatewayID: id}
		s.config.Storage.Driver = "memory"
		if err := s.initEdgeRegistry(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.close)
		return s
	}
	front := newGateway("ingress")
	peer := newGateway("paired")
	peer.edgeRegistry = front.edgeRegistry
	mux := http.NewServeMux()
	peer.mountEdgeRPC(mux)
	peer.mountEdgeHTTP(mux)
	peerServer := httptest.NewServer(mux)
	defer peerServer.Close()
	front.config.Edge.Gateways = map[string]string{"paired": peerServer.URL}
	if err := front.initPreview(); err != nil {
		t.Fatal(err)
	}
	h := front.handler(func() bool { return true })
	server := httptest.NewServer(h)
	defer server.Close()
	bearer, err := keys[identity.Gateway].MintAccess(owner)
	if err != nil {
		t.Fatal(err)
	}

	pub, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := front.edgeRegistry.Start(ctx, edge.PairStart{DeviceName: "preview-station", OSArch: "linux/amd64", PublicKey: pub})
	if err != nil {
		t.Fatal(err)
	}
	info, err := front.edgeRegistry.PairInfo(ctx, owner, ticket.UserCode)
	if err != nil {
		t.Fatal(err)
	}
	if err := front.edgeRegistry.Approve(ctx, owner, ticket.UserCode, info.Fingerprint); err != nil {
		t.Fatal(err)
	}
	paired, err := front.edgeRegistry.Poll(ctx, edge.PairPoll{PairID: ticket.PairID, Signature: ed25519.Sign(private, edge.PairProofMessage(ticket.PairID))})
	if err != nil {
		t.Fatal(err)
	}
	target := edge.Target{DeviceID: paired.DeviceID, MountID: edge.MountID(paired.DeviceID, "repo")}
	spec := edge.MountSpec{Alias: "repo", RootPathDisplay: "repo", ExecPolicy: edge.LocalOptIn, Capabilities: edge.Capabilities{Read: true, PreviewPorts: []int{port}}}
	auth := func(ctx context.Context) (http.Header, error) {
		ch, err := peer.edgeAccess.challenge(ctx, paired.DeviceID)
		if err != nil {
			return nil, err
		}
		wire, _ := json.Marshal([]edge.MountSpec{spec})
		encoded := base64.RawURLEncoding.EncodeToString(wire)
		h := make(http.Header)
		h.Set(edge.HeaderDevice, paired.DeviceID)
		h.Set(edge.HeaderMounts, encoded)
		h.Set(edge.HeaderNonce, ch.Nonce)
		h.Set(edge.HeaderSignature, base64.RawURLEncoding.EncodeToString(ed25519.Sign(private, edge.ConnectProofMessage(paired.DeviceID, ch.Nonce, encoded))))
		return h, nil
	}
	verifier, err := identity.NewEdgeVerifier(peer.edgeAccess.jwks)
	if err != nil {
		t.Fatal(err)
	}
	var dials atomic.Int32
	preview := func(ctx context.Context, q edge.PreviewStream) (net.Conn, error) {
		claims, err := verifier.VerifyEdgePreview(q)
		if err != nil || q.Owner != owner || q.MountID != target.MountID || q.DeviceID != target.DeviceID || !spec.Capabilities.Allows(edge.Preview, q.Port) {
			return nil, api.ErrForbidden
		}
		dials.Add(1)
		return transport.DialLocalPreview(ctx, q.Port, claims.VerifiedDeadline())
	}
	deviceCtx, stopDevice := context.WithCancel(ctx)
	deviceDone := make(chan error, 1)
	go func() {
		deviceDone <- transport.ConnectWithPreview(deviceCtx, "ws"+strings.TrimPrefix(peerServer.URL, "http")+agentAPIPrefix+"/edge/connect", nil, auth,
			func(context.Context, edge.Request) (edge.Response, error) { return edge.Response{}, api.ErrForbidden }, preview)
	}()
	defer func() { stopDevice(); <-deviceDone }()
	for {
		id, err := front.edgeRegistry.DeviceIdentity(ctx, target.DeviceID)
		if err == nil && id.ConnectionID != "" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("missing device connection")
		case <-time.After(time.Millisecond * 5):
		}
	}
	const agent = "local-preview"
	_, err = front.agents.Create(ctx, owner, registry.Definition{ID: agent, Archetype: registry.Companion},
		registry.Version{SystemPrompt: "Preview the paired workspace.", SandboxPolicy: registry.ClientEdge, ToolPolicy: registry.ToolPolicy{AllowedTools: []string{"edge_expose_port"}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = front.agents.Install(ctx, owner, agent, registry.InstallOptions{}); err != nil {
		t.Fatal(err)
	}
	session, err := repo.OpenAgentSession(ctx, owner, agent, "local preview")
	if err != nil {
		t.Fatal(err)
	}
	if err = front.edgeRegistry.Bind(ctx, owner, session.ID, target); err != nil {
		t.Fatal(err)
	}
	run, err := repo.CreateRun(ctx, store.Run{Owner: owner, SessionID: session.ID, Input: json.RawMessage("{}")})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := repo.ClaimRun(ctx, "preview-worker", time.Minute)
	if err != nil || claim == nil {
		t.Fatal("missing run claim", err)
	}
	open := func(p, status int) string {
		t.Helper()
		data, _ := json.Marshal(map[string]any{"sandbox_id": hands.OwnerKey(owner), "agent_id": agent, "agent_version": session.AgentVersion, "port": p, "visibility": "private", "device_id": target.DeviceID, "mount_id": target.MountID})
		if err := repo.AppendRunEvent(ctx, *claim, store.RunEvent{Type: "agent.preview.ready", Data: data}); err != nil {
			t.Fatal(err)
		}
		evs, err := repo.ListRunEvents(ctx, owner, session.ID, 0, 32)
		if err != nil {
			t.Fatal(err)
		}
		path := fmt.Sprintf("%s/sessions/%s/runs/%s/previews/%d/open", agentAPIPrefix, session.ID, run.ID, evs[len(evs)-1].Seq)
		rec := requestAPI(t, h, "POST", path, bearer, "", "", status)
		if status != 200 {
			return ""
		}
		var result struct{ URL string }
		if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result.URL
	}
	otherPort := 3000
	if port == otherPort {
		otherPort = 3001
	}
	open(otherPort, 403)
	if dials.Load() != 0 {
		t.Fatal("disallowed port reached device")
	}
	address := open(port, 200)
	u, err := url.Parse(address)
	if err != nil {
		t.Fatal(err)
	}
	browser := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
	}}}
	defer browser.CloseIdleConnections()
	get := func(status int) {
		t.Helper()
		req, _ := http.NewRequestWithContext(ctx, "GET", address, nil)
		req.Header.Set("Cookie", "owner=private")
		req.Header.Set("Authorization", "Bearer secret")
		res, err := browser.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != status || res.Header.Get("Set-Cookie") != "" || status == 200 && string(body) != assetBody {
			t.Fatalf("preview status=%d body length=%d err=%v", res.StatusCode, len(body), err)
		}
	}
	get(200)
	// The receiving gateway checks its own registry even if another gateway
	// signed an otherwise well-formed stream grant for a mismatched principal.
	currentDevice, err := front.edgeRegistry.DeviceIdentity(ctx, target.DeviceID)
	if err != nil {
		t.Fatal(err)
	}
	revision, err := front.edgeRegistry.BindingRevision(ctx, owner, session.ID, target)
	if err != nil {
		t.Fatal(err)
	}
	testPeerPreviewScope(t, front, currentDevice, edge.PreviewStream{
		Owner: owner, DeviceID: target.DeviceID, MountID: target.MountID, SessionID: session.ID,
		RunID: run.ID, AgentID: agent, AgentVersion: session.AgentVersion, Port: port,
		BindingRevision: revision, Generation: currentDevice.ConnectionID,
	}, &dials)
	closeWhileActive := func(revoke func()) {
		t.Helper()
		ws, _, err := websocket.Dial(ctx, "ws://"+u.Host+"/ws", &websocket.DialOptions{HTTPClient: browser})
		if err != nil {
			t.Fatal(err)
		}
		defer ws.CloseNow()
		if err := ws.Write(ctx, websocket.MessageText, []byte("test")); err != nil {
			t.Fatal(err)
		}
		_, msg, err := ws.Read(ctx)
		if err != nil || string(msg) != "test" {
			t.Fatal("WebSocket echo", err)
		}
		revoke()
		until, done := context.WithTimeout(ctx, time.Second)
		defer done()
		if _, _, err = ws.Read(until); err == nil || errors.Is(until.Err(), context.DeadlineExceeded) {
			t.Fatal("open WebSocket survived revocation", err)
		}
	}
	current, err := front.edgeRegistry.DeviceIdentity(ctx, target.DeviceID)
	if err != nil {
		t.Fatal(err)
	}
	closeWhileActive(func() {
		peer.edgeAccess.disconnect(edgeRevocation{Device: target.DeviceID})
	})
	for {
		id, err := front.edgeRegistry.DeviceIdentity(ctx, target.DeviceID)
		if err == nil && id.ConnectionID != "" && id.ConnectionID != current.ConnectionID {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("device failed to reconnect")
		case <-time.After(5 * time.Millisecond):
		}
	}
	get(403)
	reopen := func() {
		t.Helper()
		address = open(port, 200)
		u, err = url.Parse(address)
		if err != nil {
			t.Fatal(err)
		}
	}
	reopen()
	closeWhileActive(func() {
		requestAPI(t, h, "DELETE", agentAPIPrefix+"/sessions/"+session.ID+"/edge-mount", bearer, "", "", 204)
	})
	get(403)
	if err = front.edgeRegistry.Bind(ctx, owner, session.ID, target); err != nil {
		t.Fatal(err)
	}
	get(403) // A fresh binding cannot revive a previously shared URL.
	reopen()
	closeWhileActive(func() {
		requestAPI(t, h, "DELETE", agentAPIPrefix+"/edge/devices/"+target.DeviceID+"/mounts/"+target.MountID, bearer, "", "", 204)
	})
	get(403)
}
