package hands

import (
	"context"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/pkg/identity"
)

type previewGuest struct {
	*Mock
	c *guestd.Client
}

func (d previewGuest) PreviewPorts(ctx context.Context, _ Resource, port int) ([]int, error) {
	return d.c.PreviewPorts(ctx, port)
}
func (d previewGuest) ProxyLocalPort(ctx context.Context, _ Resource, port int) (io.ReadWriteCloser, error) {
	return d.c.ProxyLocalPort(ctx, port)
}

func TestPreviewGuestAndAuthenticatedHandsRelay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	echo := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/asset" {
			w.Write([]byte("guest asset"))
			return
		}
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		for {
			k, b, err := c.Read(r.Context())
			if err != nil {
				return
			}
			if err := c.Write(r.Context(), k, b); err != nil {
				return
			}
		}
	}))
	defer echo.Close()
	port := echo.Listener.Addr().(*net.TCPAddr).Port
	dir := t.TempDir()
	token := strings.Repeat("g", 40)
	debug := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer debug.Close()
	g, err := guestd.New(ctx, guestd.Config{InstanceID: "preview-guest", Token: token, Workspace: filepath.Join(dir, "workspace"), StateDir: filepath.Join(dir, "state"), BrowserURL: debug.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go g.Serve(l)
	c, err := guestd.NewClient("preview-guest", token, func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp4", l.Addr().String())
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got, err := c.PreviewPorts(ctx, port)
	if err != nil || len(got) != 1 || got[0] != port {
		t.Fatalf("port discovery: %v %v", got, err)
	}
	for _, p := range []int{0, 22, 5900, 9222, 17381, 17382, 65536, debug.Listener.Addr().(*net.TCPAddr).Port, l.Addr().(*net.TCPAddr).Port} {
		if _, err := c.ProxyLocalPort(ctx, p); err == nil {
			t.Fatalf("control port %d accepted", p)
		}
		if p != 0 {
			if _, err := c.PreviewPorts(ctx, p); err == nil {
				t.Fatalf("control port %d discoverable", p)
			}
		}
	}
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	var authorized atomic.Bool
	authorized.Store(true)
	check := func(ctx context.Context, o api.Scope, a identity.Actor) error {
		if !authorized.Load() || o != alice || a.SessionID != "preview-session" || a.AgentID != api.DefaultAgentID || identity.ManualControlScope(ctx) != wire.PreviewScope {
			return api.ErrForbidden
		}
		return nil
	}
	service := fixture(t, previewGuest{NewMock(), c}, Config{})
	h, err := service.SignedHandler(keys[identity.Computerd], check)
	if err != nil {
		t.Fatal(err)
	}
	node := httptest.NewServer(h)
	defer node.Close()
	sign := func(_ context.Context, o api.Scope, s string, h http.Header) error {
		p, err := keys[identity.Gateway].MintUserControl(o, s, api.DefaultAgentID, 1, []string{wire.PreviewScope})
		if err != nil {
			return err
		}
		w, err := keys[identity.Gateway].MintWorkload(identity.Computerd)
		if err != nil {
			return err
		}
		h.Set("Authorization", "Bearer "+w)
		h.Set(identity.PassportHeader, p)
		h.Set(wire.SessionHeader, base64.RawURLEncoding.EncodeToString([]byte(s)))
		return nil
	}
	cli, err := wire.NewSignedClient(node.URL, sign, node.Client())
	if err != nil {
		t.Fatal(err)
	}
	open := func(owner api.Scope, sid string, hostPort int) (net.Conn, error) {
		url, headers, err := cli.PreviewEndpoint(ctx, owner, sid, wire.OwnerKey(owner), hostPort)
		if err != nil {
			return nil, err
		}
		ws, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: headers, Subprotocols: []string{"binary"}})
		if err != nil {
			return nil, err
		}
		return websocket.NetConn(ctx, ws, websocket.MessageBinary), nil
	}
	for _, test := range []struct {
		o api.Scope
		s string
	}{{bob, "preview-session"}, {alice, "foreign-session"}} {
		if conn, err := open(test.o, test.s, port); err == nil {
			conn.Close()
			t.Fatal("accepted foreign owner or session")
		}
	}
	tunnel := &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) { return open(alice, "preview-session", port) }, DisableKeepAlives: true}
	defer tunnel.CloseIdleConnections()
	browser := &http.Client{Transport: tunnel}
	addr := "http://inside:" + strconv.Itoa(port)
	req, _ := http.NewRequestWithContext(ctx, "GET", addr+"/asset", nil)
	res, err := browser.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(res.Body)
	res.Body.Close()
	if err != nil || string(b) != "guest asset" {
		t.Fatalf("HTTP: %s %v", b, err)
	}
	ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(addr, "http")+"/hmr", &websocket.DialOptions{HTTPClient: browser})
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	if err = ws.Write(ctx, websocket.MessageText, []byte("hmr update")); err != nil {
		t.Fatal(err)
	}
	_, b, err = ws.Read(ctx)
	if err != nil || string(b) != "hmr update" {
		t.Fatalf("HMR: %q %v", b, err)
	}
	authorized.Store(false)
	if _, _, err = ws.Read(ctx); err == nil {
		t.Fatal("revoked preview remained connected")
	}
}
