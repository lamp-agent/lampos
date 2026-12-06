package gateway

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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/search"
)

var webTestOwner = api.Scope{TenantID: "test", UserID: "researcher"}

func TestComputerBrowserProvenance(t *testing.T) {
	defs, err := (operationalTools{hands: &handsAdapter{}}).List(t.Context(), webTestOwner)
	if err != nil {
		t.Fatal(err)
	}
	var browser []string
	for _, def := range defs {
		isBrowser := strings.HasPrefix(def.Name, "computer_browser_")
		if def.UntrustedOutput != (isBrowser || def.Name == "computer_desktop_snapshot") || def.RemoteHTTP {
			t.Fatalf("incorrect provenance for %q", def.Name)
		}
		if !json.Valid(def.Parameters) {
			t.Fatalf("invalid schema for %q", def.Name)
		}
		if isBrowser {
			browser = append(browser, def.Name)
		}
	}
	slices.Sort(browser)
	want := []string{"computer_browser_click", "computer_browser_download", "computer_browser_extract", "computer_browser_hover",
		"computer_browser_navigate", "computer_browser_press", "computer_browser_screenshot",
		"computer_browser_scroll", "computer_browser_select", "computer_browser_snapshot", "computer_browser_type"}
	if !slices.Equal(browser, want) {
		t.Fatalf("discovered %v, want %v", browser, want)
	}
}

func TestWebSearchSearXNG(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != "GET" || r.URL.Path != "/search" || r.URL.Query().Get("q") != "Go & web" || r.URL.Query().Get("format") != "json" || len(r.URL.Query()) != 2 {
			t.Error("unexpected configured search request")
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"results":[{"url":"http://localhost/","title":"local"},{"url":"https://official.org/source","title":"One &amp; two","content":"Research <b>excerpt</b>"},{"url":"https://other.org/","title":"Other"}]}`)
	}))
	defer upstream.Close()
	web, err := newWebTools(WebToolsConfig{Providers: []search.Endpoint{{Protocol: "searxng", URL: upstream.URL}}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	o := operationalTools{web: web}
	defs, err := o.List(t.Context(), webTestOwner)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"web_fetch", "web_search"} {
		if !slices.ContainsFunc(defs, func(d providers.ToolDefinition) bool {
			return d.Name == name && d.UntrustedOutput && !d.RemoteHTTP && json.Valid(d.Parameters)
		}) {
			t.Fatalf("missing %s", name)
		}
		if side, err := o.SideEffect(t.Context(), webTestOwner, name); err != nil || side != api.ReadOnly {
			t.Fatalf("%s side=%s err=%v", name, side, err)
		}
	}
	call := providers.ToolCall{Name: "web_search", Arguments: `{"query":"Go & web","max_results":1}`}
	b, err := o.Invoke(t.Context(), webTestOwner, call)
	if err != nil {
		t.Fatal(err)
	}
	var got struct{ Results []search.Result }
	if json.Unmarshal(b, &got) != nil || len(got.Results) != 1 || got.Results[0].Title != "One & two" || got.Results[0].URL != "https://official.org/source" || got.Results[0].Snippet != "Research excerpt" {
		t.Fatalf("results %s", b)
	}
	if _, err = o.Invoke(t.Context(), api.Scope{}, call); err == nil {
		t.Fatal("missing scope accepted")
	}
	for _, args := range []string{`{"query":" "}`, `{"query":"x","max_results":11}`, `{"query":"x","url":"https://any.org"}`, `[]`} {
		call.Arguments = args
		if _, err = o.Invoke(t.Context(), webTestOwner, call); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("invalid %s: %v", args, err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("search endpoint called %d times", calls.Load())
	}
}

func TestWebSearchUnavailableAndErrors(t *testing.T) {
	web, err := newWebTools(WebToolsConfig{}, nil, nil)
	if err != nil || !slices.Equal(web.names(), []string{"web_fetch"}) {
		t.Fatalf("%v %v", web.names(), err)
	}
	call := providers.ToolCall{Name: "web_search", Arguments: `{"query":"find this"}`}
	if _, err := (operationalTools{web: web}).Invoke(t.Context(), webTestOwner, call); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	off, err := newWebTools(WebToolsConfig{DisableFetch: true}, nil, nil)
	if err != nil || len(off.names()) > 0 {
		t.Fatal("tools unexpectedly enabled")
	}
	for _, url := range []string{"ftp://localhost/", "http://user@service/", "http://service/?old=query", "/search"} {
		if _, err := newWebTools(WebToolsConfig{Providers: []search.Endpoint{{Protocol: "searxng", URL: url}}}, nil, nil); err == nil {
			t.Fatal(url)
		}
	}
	var sent atomic.Int32
	dest := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { sent.Add(1) }))
	defer dest.Close()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, dest.URL, 302)
		case "/invalid":
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, "{}")
		case "/empty":
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"results":[]}`)
		default:
			w.WriteHeader(429)
		}
	}))
	defer upstream.Close()
	for _, path := range []string{"/redirect", "/invalid", "/error", "/empty"} {
		search, err := newWebTools(WebToolsConfig{Providers: []search.Endpoint{{Protocol: "searxng", URL: upstream.URL + path}}}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		b, err := search.invoke(t.Context(), webTestOwner, call)
		if path == "/empty" {
			if err != nil || string(b) != `{"results":[]}` {
				t.Fatalf("empty results %s %v", b, err)
			}
			continue
		}
		if err == nil || len(b) != 0 {
			t.Fatalf("fabricated results %s %v", b, err)
		}
		if strings.Contains(err.Error(), "find this") {
			t.Fatal("query included in error")
		}
	}
	if sent.Load() != 0 {
		t.Fatal("search endpoint redirected")
	}
}

func TestWebToolSSRFDoesNotAuditDestination(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "audit")
	t.Setenv("LAMP_AUDIT_DIR", dir)
	stop, err := telemetry.StartAudit("lamp-runtime")
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	web, err := newWebTools(WebToolsConfig{}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	args, _ := json.Marshal(map[string]string{"url": "https://127.0.0.1/private?code=secret"})
	_, err = (operationalTools{web: web}).Invoke(t.Context(), webTestOwner, providers.ToolCall{Name: "web_fetch", Arguments: string(args)})
	if !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("private fetch: %v", err)
	}
	stop()
	files, err := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	if err != nil || len(files) != 1 {
		t.Fatal("missing audit segment", err)
	}
	b, err := os.ReadFile(files[0])
	if err != nil || strings.Count(string(b), "ssrf_block") != 1 || strings.Contains(string(b), "127.0.0.1") || strings.Contains(string(b), "secret") {
		t.Fatal("incorrect SSRF audit", err)
	}
}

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
	w, err := newWebTools(WebToolsConfig{}, nil, nil)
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
		return (operationalTools{web: w}).Invoke(ctx, webTestOwner, providers.ToolCall{Name: "web_fetch", Arguments: string(args)})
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
	if err := checkWebRedirect(req, []*http.Request{via}); !errors.Is(err, api.ErrForbidden) {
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
			_, err = (operationalTools{web: w}).Invoke(ctx, webTestOwner, call)
			if tc.wantRequests == 1 && !errors.Is(err, api.ErrForbidden) || tc.wantRequests == 2 && err != nil {
				t.Fatalf("redirect result: %v", err)
			}
			if n := calls.Load() - before; n != tc.wantRequests {
				t.Fatalf("issued %d requests, wanted %d", n, tc.wantRequests)
			}
		})
	}
}
