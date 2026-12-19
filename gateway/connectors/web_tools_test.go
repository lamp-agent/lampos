package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

var webTestOwner = api.Scope{TenantID: "test", UserID: "researcher"}

func TestWebDialPinsEveryAddress(t *testing.T) {
	d := newWebDialer()
	assigned := netip.MustParseAddr("8.8.4.4")
	d.interfaces = func() ([]net.Addr, error) {
		return []net.Addr{&net.IPNet{IP: net.IP(assigned.AsSlice()), Mask: net.CIDRMask(32, 32)}}, nil
	}
	valid := netip.MustParseAddr("8.8.8.8")
	var answers []netip.Addr
	var dialed []string
	d.lookup = func(_ context.Context, family, host string) ([]netip.Addr, error) {
		if host != "public.org." || family != "ip" {
			t.Fatal("unexpected resolution", family, host)
		}
		return answers, nil
	}
	d.connect = func(_ context.Context, _ string, addr string) (net.Conn, error) {
		dialed = append(dialed, addr)
		a, b := net.Pipe()
		b.Close()
		return a, nil
	}
	for _, ip := range []string{"127.0.0.1", "10.0.1.2", "169.254.169.254", "100.100.100.200", "168.63.129.16", "::ffff:192.168.0.1", "fe80::1", "fd00::1", "64:ff9b::a00:1", assigned.String()} {
		answers = []netip.Addr{valid, netip.MustParseAddr(ip)}
		if c, err := d.dial(t.Context(), "tcp", "Public.org:443"); err == nil || c != nil {
			t.Fatalf("permitted %s", ip)
		}
	}
	if len(dialed) != 0 {
		t.Fatalf("tried disallowed answer set: %v", dialed)
	}
	answers = []netip.Addr{valid}
	c, err := d.dial(t.Context(), "tcp", "Public.org:443")
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	if !slices.Equal(dialed, []string{"8.8.8.8:443"}) {
		t.Fatal(dialed)
	}
}

func TestWebFetchValidatesEveryHopAndBoundsContent(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Host != "public.org" || r.Header.Get("Referer") != "" || r.Header.Get("Cookie") != "" || r.Header.Get("Baggage") != "" {
			t.Error("unexpected host or headers")
		}
		switch r.URL.Path {
		case "/start":
			http.Redirect(w, r, "/page", 302)
		case "/next":
			http.Redirect(w, r, "http://other.org/page", 302)
		case "/page":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			io.WriteString(w, `<head><title>head</title></head><main>Read &amp; <b>cite</b><script>hidden</script><style>hidden</style></main>`)
		case "/local":
			http.Redirect(w, r, "http://127.0.0.1/", 302)
		case "/loop":
			http.Redirect(w, r, "/loop", 302)
		case "/json":
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, "{}")
		case "/large":
			w.Header().Set("Content-Type", "text/plain")
			w.(http.Flusher).Flush()
			io.WriteString(w, strings.Repeat("x", webBodyLimit+1))
		case "/long":
			w.Header().Set("Content-Type", "text/plain")
			io.WriteString(w, strings.Repeat("\u2605", webTextLimit))
		case "/latin":
			w.Header().Set("Content-Type", "text/plain; charset=iso-8859-1")
			w.Write([]byte{'c', 'a', 'f', 0xe9})
		case "/broken":
			w.Header().Set("Content-Type", "text/plain")
			w.Write([]byte{0xff})
		case "/gzip":
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Set("Content-Encoding", "gzip")
		}
	}))
	defer server.Close()
	w, err := NewWebTools(WebToolsConfig{}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	d := newWebDialer()
	d.lookup = func(_ context.Context, _, name string) ([]netip.Addr, error) {
		if name != "public.org." {
			return nil, fmt.Errorf("unexpected DNS name %q", name)
		}
		return []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil
	}
	d.interfaces = func() ([]net.Addr, error) { return nil, nil }
	d.connect = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address != "8.8.8.8:80" {
			return nil, fmt.Errorf("unexpected dial address %q", address)
		}
		return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
	}
	w.fetch.Transport.(*http.Transport).DialContext = d.dial
	// Even if instrumented, the transport must not recreate internal baggage
	// on the original request or any redirect hop.
	w.fetch.Transport = telemetry.Transport(w.fetch.Transport)
	ctx := telemetry.Extract(t.Context(), http.Header{"Baggage": {"internal=private"}})
	get := func(target string) (json.RawMessage, error) {
		args, _ := json.Marshal(map[string]string{"url": target})
		return w.Invoke(ctx, webTestOwner, providers.ToolCall{Name: "web_fetch", Arguments: string(args)})
	}
	b, err := get("http://public.org/start")
	if err != nil {
		t.Fatal(err)
	}
	var page struct {
		URL, Text string
		Truncated bool
	}
	if json.Unmarshal(b, &page) != nil || page.URL != "http://public.org/page" || page.Text != "Read & cite" || page.Truncated {
		t.Fatalf("%s", b)
	}
	b, err = get("http://public.org/latin")
	if err != nil || json.Unmarshal(b, &page) != nil || page.Text != "caf\u00e9" {
		t.Fatalf("decoded %s %v", b, err)
	}
	b, err = get("http://public.org/long")
	if err != nil || json.Unmarshal(b, &page) != nil || !page.Truncated || len(page.Text) > webTextLimit || !utf8.ValidString(page.Text) {
		t.Fatalf("truncation %d %v", len(b), err)
	}
	for _, path := range []string{"/local", "/loop", "/json", "/large", "/broken", "/gzip"} {
		if _, err := get("http://public.org" + path); err == nil {
			t.Fatalf("accepted %s", path)
		}
	}
	before := calls.Load()
	for _, raw := range []string{"file:///tmp/x", "http://user@public.org/", "http://localhost/", "http://public.org:8080/", "http://10.0.0.1/", "http://metadata.google.internal/"} {
		if _, err := get(raw); err == nil {
			t.Fatal(raw)
		}
	}
	if calls.Load() != before {
		t.Fatalf("invalid hosts triggered %d requests", calls.Load()-before)
	}
	req, _ := http.NewRequest("GET", "http://public.org/", nil)
	via, _ := http.NewRequest("GET", "https://public.org/", nil)
	if err := CheckWebRedirect(req, []*http.Request{via}); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name, path   string
		trustDomain  bool
		wantRequests int32
	}{
		{"search URL does not grant another path", "/start", false, 1},
		{"new host requires separate approval", "/next", true, 1},
		{"granted host permits another path", "/start", true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, err := ifc.WithTracker(t.Context(), ifc.State{}, 1, nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.trustDomain {
				if err := ifc.Seed(ctx, nil, []string{"public.org"}); err != nil {
					t.Fatal(err)
				}
			}
			if err := ifc.ObserveSearch(ctx, `{"results":[{"url":"http://public.org/start"}]}`); err != nil {
				t.Fatal(err)
			}
			call := providers.ToolCall{Name: "web_fetch", Arguments: fmt.Sprintf(`{"url":"http://public.org%s"}`, tc.path)}
			before := calls.Load()
			_, err = w.Invoke(ctx, webTestOwner, call)
			if tc.wantRequests == 1 && !errors.Is(err, api.ErrForbidden) || tc.wantRequests == 2 && err != nil {
				t.Fatalf("redirect result: %v", err)
			}
			if n := calls.Load() - before; n != tc.wantRequests {
				t.Fatalf("issued %d requests, wanted %d", n, tc.wantRequests)
			}
		})
	}
}
