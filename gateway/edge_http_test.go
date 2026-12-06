package gateway

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/redis/go-redis/v9"
)

func TestEdgePairConnectReplayAndLiveRevocation(t *testing.T) {
	checkEdgeHandshake(t, "")
}

func TestEdgeTwoIngressChallengeAndLiveRevocation(t *testing.T) {
	checkEdgeHandshake(t, edgeTestValkey(t))
}

func checkEdgeHandshake(t *testing.T, valkey string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	me := api.Scope{TenantID: "edge-one", UserID: "owner"}
	other := api.Scope{TenantID: "edge-two", UserID: "owner"}
	repo := store.NewMemory()
	s := &service{roles: Roles{Gateway: true, Harness: true}, repo: repo, access: &access{userAuthority: keys[identity.Gateway], keys: []credentials{{me, sha256.Sum256([]byte("owner"))}, {other, sha256.Sum256([]byte("foreign"))}}}}
	s.config.Edge.Enabled = true
	s.config.Storage.Driver = "memory"
	if valkey != "" {
		s.config.Edge.GatewayID = "edge-pairing"
		s.cache = redis.NewClient(&redis.Options{Addr: valkey})
	}
	if err = s.initEdgeRegistry(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.close()
	mux := http.NewServeMux()
	s.mountEdgeHTTP(mux)
	server := httptest.NewTLSServer(mux)
	defer server.Close()
	deviceServer := server
	if valkey != "" {
		// Two ingress replicas share the registry and Valkey, each serving
		// its own HTTPS socket, WebSocket connections, and subscription.
		peer := &service{config: s.config, roles: s.roles, repo: repo, access: s.access, cache: redis.NewClient(&redis.Options{Addr: valkey})}
		peer.config.Edge.GatewayID = "edge-connections"
		if err := peer.initEdgeRegistry(ctx); err != nil {
			t.Fatal(err)
		}
		defer peer.close()
		peer.edgeRegistry = s.edgeRegistry
		peerMux := http.NewServeMux()
		peer.mountEdgeHTTP(peerMux)
		deviceServer = httptest.NewTLSServer(peerMux)
		defer deviceServer.Close()
	}
	apiBase := server.URL + agentAPIPrefix
	call := func(method, path, token string, v any, status int, dst any) {
		t.Helper()
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, method, apiBase+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != status {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("%s %s: got %d: %s", method, path, resp.StatusCode, b)
		}
		if dst != nil {
			if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
				t.Fatal(err)
			}
		}
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	var ticket edge.PairTicket
	if valkey == "" {
		ctl, e := defcon.New(defcon.Config{}, nil)
		if e != nil {
			t.Fatal(e)
		}
		restore, e := defcon.Install(ctl)
		if e != nil {
			t.Fatal(e)
		}
		defer restore()
		if e = ctl.Override(ctx, defcon.SafeReadonly); e != nil {
			t.Fatal(e)
		}
		call("POST", "/edge/pair/start", "", edge.PairStart{DeviceName: "Laptop", OSArch: "linux/amd64", PublicKey: pub}, 429, nil)
		call("GET", "/edge/devices", "owner", nil, 200, nil)
		if e = ctl.Override(ctx, defcon.Normal); e != nil {
			t.Fatal(e)
		}
	}
	call("POST", "/edge/pair/start", "", edge.PairStart{DeviceName: "Laptop", OSArch: "linux/amd64", PublicKey: pub}, 201, &ticket)
	poll := edge.PairPoll{PairID: ticket.PairID, Signature: ed25519.Sign(priv, edge.PairProofMessage(ticket.PairID))}
	var result edge.PairResult
	call("POST", "/edge/pair/poll", "", poll, 200, &result)
	if result.Status != edge.Pending || len(result.ServerJWKS) != 0 {
		t.Fatalf("unexpected pending state")
	}
	var info edge.PairInfo
	code := map[string]string{"user_code": ticket.UserCode}
	call("POST", "/edge/pair/lookup", "", code, 401, nil)
	call("POST", "/edge/pair/lookup", "owner", code, 200, &info)
	code["key_fingerprint"] = info.Fingerprint
	call("POST", "/edge/pair/approve", "owner", code, 204, nil)
	call("POST", "/edge/pair/poll", "", poll, 200, &result)
	if result.Status != edge.Approved || result.TenantID != me.TenantID || result.UserID != me.UserID {
		t.Fatal("missing paired owner")
	}
	if _, err := identity.NewEdgeVerifier(result.ServerJWKS); err != nil {
		t.Fatal(err)
	}
	var foreign struct {
		Items []edge.Device `json:"items"`
	}
	call("GET", "/edge/devices", "foreign", nil, 200, &foreign)
	if len(foreign.Items) != 0 {
		t.Fatal("foreign device leaked")
	}
	var challenge edge.Challenge
	call("POST", "/edge/challenge", "", edge.ChallengeRequest{DeviceID: result.DeviceID}, 200, &challenge)
	spec := edge.MountSpec{Alias: "docs", RootPathDisplay: "docs", ExecPolicy: edge.LocalOptIn, Capabilities: edge.Capabilities{Read: true, Write: true, PreviewPorts: []int{3000}}}
	mounts, _ := json.Marshal([]edge.MountSpec{spec})
	encoded := base64.RawURLEncoding.EncodeToString(mounts)
	h := http.Header{}
	h.Set(edge.HeaderDevice, result.DeviceID)
	h.Set(edge.HeaderNonce, challenge.Nonce)
	h.Set(edge.HeaderMounts, encoded)
	dial := func(headers http.Header) (*websocket.Conn, *http.Response, error) {
		return websocket.Dial(ctx, strings.Replace(deviceServer.URL, "https://", "wss://", 1)+agentAPIPrefix+"/edge/connect", &websocket.DialOptions{HTTPClient: deviceServer.Client(), HTTPHeader: headers, Subprotocols: []string{"lamp.edge.read.v1"}})
	}
	deny := func(h http.Header) {
		t.Helper()
		c, resp, err := dial(h)
		if c != nil {
			c.CloseNow()
		}
		if err == nil || resp == nil || resp.StatusCode != 403 {
			t.Fatalf("unexpected handshake result %#v %v", resp, err)
		}
	}
	h.Set(edge.HeaderSignature, base64.RawURLEncoding.EncodeToString(ed25519.Sign(priv, []byte("incorrect transcript"))))
	deny(h)
	h.Set(edge.HeaderSignature, base64.RawURLEncoding.EncodeToString(ed25519.Sign(priv, edge.ConnectProofMessage(result.DeviceID, challenge.Nonce, encoded))))
	escalated := spec
	escalated.Capabilities.Exec = true
	tampered, err := json.Marshal([]edge.MountSpec{escalated})
	if err != nil {
		t.Fatal(err)
	}
	changed := h.Clone()
	changed.Set(edge.HeaderMounts, base64.RawURLEncoding.EncodeToString(tampered))
	deny(changed)
	origin := h.Clone()
	origin.Set("Origin", "https://foreign.invalid")
	deny(origin)
	c, _, err := dial(h)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	deny(h) // this valid proof has already been consumed
	for {
		v, err := s.edgeRegistry.DeviceIdentity(ctx, result.DeviceID)
		if err != nil {
			t.Fatal(err)
		}
		if v.ConnectionID != "" {
			if !v.Capabilities.Allows(edge.Write, 0) || v.Capabilities.Allows(edge.Exec, 0) || !v.Capabilities.Allows(edge.Preview, 3000) || v.Capabilities.Allows(edge.Preview, 5173) {
				t.Fatal("registered authority differs from signed device flags")
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("online presence missing")
		case <-time.After(5 * time.Millisecond):
		}
	}
	_, session, err := repo.EnsureDot(ctx, me)
	if err != nil {
		t.Fatal(err)
	}
	target := edge.Target{DeviceID: result.DeviceID, MountID: edge.MountID(result.DeviceID, spec.Alias)}
	bindPath := "/sessions/" + session.ID + "/edge-mount"
	call("PUT", bindPath, "owner", target, 200, nil)
	var got edge.Target
	call("GET", bindPath, "owner", nil, 200, &got)
	if got != target {
		t.Fatal("incorrect binding")
	}
	mountPath := "/edge/devices/" + target.DeviceID + "/mounts/" + target.MountID
	call("DELETE", mountPath, "foreign", nil, 403, nil)
	call("DELETE", mountPath, "owner", nil, 204, nil)
	until, done := context.WithTimeout(ctx, time.Second)
	defer done()
	for {
		_, _, err = c.Read(until)
		if err != nil {
			break
		}
	}
	if until.Err() != nil {
		t.Fatal("live WS outlasted revocation")
	}
	var cleared edge.Target
	call("GET", bindPath, "owner", nil, 200, &cleared)
	if cleared != (edge.Target{}) {
		t.Fatalf("revoked mount is still bound: %+v", cleared)
	}
	call("DELETE", "/edge/devices/"+target.DeviceID, "owner", nil, 204, nil)
}

func edgeTestValkey(t *testing.T) string {
	t.Helper()
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		addr = os.Getenv("LAMP_TEST_REDIS_ADDR")
	}
	if addr == "" {
		t.Skip("set LAMP_TEST_VALKEY_ADDR for cross-replica edge test")
	}
	return addr
}

func TestEdgeNonceAcrossValkeyGateways(t *testing.T) {
	addr := edgeTestValkey(t)
	one := redis.NewClient(&redis.Options{Addr: addr})
	defer one.Close()
	two := redis.NewClient(&redis.Options{Addr: addr})
	defer two.Close()
	a, b := newEdgeAccess(one, nil, time.Now), newEdgeAccess(two, nil, time.Now)
	ctx := t.Context()
	device := newUUID()
	ch, err := a.challenge(ctx, device)
	if err != nil {
		t.Fatal(err)
	}
	if err = b.consume(ctx, newUUID(), ch.Nonce); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("nonce bound to different device: %v", err)
	}
	results := make(chan error, 12)
	for i := range 12 {
		go func() {
			issuer := a
			if i%2 == 0 {
				issuer = b
			}
			results <- issuer.consume(ctx, device, ch.Nonce)
		}()
	}
	wins := 0
	for range 12 {
		err := <-results
		if err == nil {
			wins++
		} else if !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
	}
	if wins != 1 {
		t.Fatalf("%d concurrent proofs accepted", wins)
	}
	ch, err = a.challenge(ctx, device)
	if err != nil {
		t.Fatal(err)
	}
	if err = one.PExpire(ctx, "lamp:edge:nonce:"+ch.Nonce, 10*time.Millisecond).Err(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	if !errors.Is(b.consume(ctx, device, ch.Nonce), api.ErrForbidden) {
		t.Fatal("expired nonce accepted")
	}
}
