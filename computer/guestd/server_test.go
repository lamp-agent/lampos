package guestd

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func rpcGuest(t testing.TB, c Config) (*Server, *Client, func(context.Context) (net.Conn, error), *atomic.Int32) {
	t.Helper()
	s, err := New(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var http2 atomic.Int32
	h := s.Handler()
	s.http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 {
			http2.Add(1)
		}
		h.ServeHTTP(w, r)
	})
	go s.Serve(l)
	t.Cleanup(func() { s.Close(); l.Close() })
	dial := func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", l.Addr().String())
	}
	caller, err := NewClient(c.InstanceID, c.Token, dial)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(caller.Close)
	return s, caller, dial, &http2
}

func TestDesktopDuplexRoutesViewAndControlToSeparateListeners(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{InstanceID: "display", Token: strings.Repeat("x", 40), Workspace: filepath.Join(dir, "workspace"), StateDir: filepath.Join(dir, "state"), EnableDesktop: true}
	s, c, _, _ := rpcGuest(t, cfg)
	addresses := make(chan string, 2)
	s.framebuffer = func(_ context.Context, network, addr string) (net.Conn, error) {
		addresses <- network + " " + addr
		link, guest := net.Pipe()
		go func() {
			defer guest.Close()
			guest.Write([]byte("frame"))
			b := make([]byte, 2)
			if _, err := io.ReadFull(guest, b); err == nil {
				guest.Write(b)
			}
		}()
		return link, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for i, control := range []bool{false, true} {
		stream, err := c.StreamDesktop(ctx, control)
		if err != nil {
			t.Fatal(err)
		}
		frame := make([]byte, 5)
		if _, err = io.ReadFull(stream, frame); err != nil || string(frame) != "frame" {
			t.Fatal(err)
		}
		if _, err = stream.Write([]byte("ok")); err != nil {
			t.Fatal(err)
		}
		echo := make([]byte, 2)
		if _, err = io.ReadFull(stream, echo); err != nil || string(echo) != "ok" {
			t.Fatal(err)
		}
		stream.Close()
		if addr := <-addresses; addr != []string{"tcp4 127.0.0.1:5901", "tcp4 127.0.0.1:5900"}[i] {
			t.Fatal(addr)
		}
	}
}
func TestGuestHTTP2FilesBoundToInstance(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	cfg := Config{InstanceID: "sandbox-A", Token: strings.Repeat("a", 48), Workspace: filepath.Join(dir, "workspace"), StateDir: filepath.Join(dir, "state"), WorkspaceQuotaBytes: 32}
	s, c, dial, h2 := rpcGuest(t, cfg)
	initial, err := c.Activity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = c.WriteFile(ctx, "résumé.txt", strings.NewReader("first")); err != nil {
		t.Fatal(err)
	}
	meta, err := c.Stat(ctx, "résumé.txt")
	if err != nil || meta.Size != 5 || meta.Directory {
		t.Fatal(meta, err)
	}
	for _, path := range []string{"../state/instance", "/outside"} {
		if _, err := c.ReadFile(ctx, path); !errors.Is(err, api.ErrInvalid) {
			t.Fatal(path, err)
		}
	}
	if err = c.WriteFile(ctx, "résumé.txt", bytes.NewBuffer(make([]byte, 33))); !errors.Is(err, errQuota) {
		t.Fatal(err)
	}
	body, err := c.ReadFile(ctx, "résumé.txt")
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(body)
	body.Close()
	if err != nil || string(b) != "first" {
		t.Fatal("partial overwrite", err)
	}
	link := filepath.Join(cfg.Workspace, "external-link")
	if err = os.Symlink(filepath.Join(cfg.StateDir, "instance"), link); err == nil {
		if _, err = c.ReadFile(ctx, "external-link"); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
		if err = c.WriteFile(ctx, "external-link", strings.NewReader("wrong")); !errors.Is(err, api.ErrForbidden) {
			t.Fatal(err)
		}
		os.Remove(link)
	}
	for _, bad := range []struct{ id, secret string }{{"sandbox-B", cfg.Token}, {cfg.InstanceID, strings.Repeat("b", 48)}} {
		other, err := NewClient(bad.id, bad.secret, dial)
		if err != nil {
			t.Fatal(err)
		}
		err = other.Health(ctx)
		other.Close()
		if !errors.Is(err, api.ErrForbidden) {
			t.Fatal("unbound client", err)
		}
	}
	final, err := c.Activity(ctx)
	if err != nil || !final.LastActivity.After(initial.LastActivity) || final.Active != 0 || h2.Load() < 6 {
		t.Fatal(final, h2.Load(), err)
	}
	c.Close()
	s.Close()
	cfg.InstanceID = "sandbox-B"
	if other, err := New(ctx, cfg); !errors.Is(err, api.ErrConflict) {
		if other != nil {
			other.Close()
		}
		t.Fatal("wrong disk identity", err)
	}
}
