package firecracker

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/computer/security"
)

func TestVMMProtocol(t *testing.T) {
	var routes []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b fields
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
			t.Error(err)
		}
		routes = append(routes, r.Method+" "+r.URL.Path)
		switch r.URL.Path {
		case "/drives/rootfs", "/drives/config":
			if b["is_read_only"] != true {
				t.Error("writable boot media")
			}
		case "/drives/workspace":
			if b["is_read_only"] != false {
				t.Error("read-only workspace")
			}
		case "/snapshot/load":
			if b["resume_vm"] != false {
				t.Error("load bypasses thaw gate")
			}
		case "/vsock":
			if b["guest_cid"] != float64(3) {
				t.Error(b)
			}
		}
		w.WriteHeader(204)
	}))
	defer srv.Close()
	m := newMonitor(func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
	})
	ctx := t.Context()
	for _, fn := range []func() error{func() error { return m.configure(ctx, security.Default()) }, func() error { return m.transition(ctx, "Paused") }, func() error { return m.snapshot(ctx) }, func() error { return m.load(ctx) }, func() error { return m.transition(ctx, "Resumed") }} {
		if err := fn(); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"PUT /machine-config", "PUT /boot-source", "PUT /drives/rootfs", "PUT /drives/workspace", "PUT /drives/config", "PUT /vsock", "PUT /actions", "PATCH /vm", "PUT /snapshot/create", "PUT /snapshot/load", "PATCH /vm"}
	if !reflect.DeepEqual(routes, want) {
		t.Fatal(routes)
	}
}
func TestVSockHandshake(t *testing.T) {
	for _, reply := range []string{"OK 4294967295\nhello", "NO 1\n", "OK 0\n", "x01234567890123456789012345678901"} {
		t.Run(fmt.Sprintf("%q", reply), func(t *testing.T) {
			c, s := net.Pipe()
			defer s.Close()
			defer c.Close()
			go func() {
				if line, _ := bufio.NewReader(s).ReadString('\n'); line == "CONNECT 17381\n" {
					io.WriteString(s, reply)
				}
			}()
			stream, err := connectGuest(t.Context(), func(context.Context) (net.Conn, error) { return c, nil })
			if reply[0:4] == "OK 4" {
				if err != nil {
					t.Fatal(err)
				}
				b := make([]byte, 5)
				if _, err = io.ReadFull(stream, b); err != nil || string(b) != "hello" {
					t.Fatal(err, string(b))
				}
			} else if err == nil {
				t.Fatal("bad reply accepted")
			}
		})
	}
	c, s := net.Pipe()
	defer s.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond*20)
	defer cancel()
	if _, err := connectGuest(ctx, func(context.Context) (net.Conn, error) { return c, nil }); err == nil {
		t.Fatal("cancel ignored")
	}
}
