package gateway

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/connectors"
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
	web, err := connectors.NewWebTools(WebToolsConfig{Providers: []search.Endpoint{{Protocol: "searxng", URL: upstream.URL}}}, nil, nil)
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
	web, err := connectors.NewWebTools(WebToolsConfig{}, nil, nil)
	if err != nil || !slices.Equal(web.Names(), []string{"web_fetch"}) {
		t.Fatalf("%v %v", web.Names(), err)
	}
	call := providers.ToolCall{Name: "web_search", Arguments: `{"query":"find this"}`}
	if _, err := (operationalTools{web: web}).Invoke(t.Context(), webTestOwner, call); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	off, err := connectors.NewWebTools(WebToolsConfig{DisableFetch: true}, nil, nil)
	if err != nil || len(off.Names()) > 0 {
		t.Fatal("tools unexpectedly enabled")
	}
	for _, url := range []string{"ftp://localhost/", "http://user@service/", "http://service/?old=query", "/search"} {
		if _, err := connectors.NewWebTools(WebToolsConfig{Providers: []search.Endpoint{{Protocol: "searxng", URL: url}}}, nil, nil); err == nil {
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
		search, err := connectors.NewWebTools(WebToolsConfig{Providers: []search.Endpoint{{Protocol: "searxng", URL: upstream.URL + path}}}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		b, err := search.Invoke(t.Context(), webTestOwner, call)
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
	web, err := connectors.NewWebTools(WebToolsConfig{}, nil, nil)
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
