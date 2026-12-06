package enrichers

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/app/stream"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

var testSession = SessionContext{TenantID: "tenant", UserID: "owner", SessionID: "s", RunID: "r", Authorization: "Bearer owner-access"}

func TestSlowBusinessCardDoesNotBlockOtherCardsOrText(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	business := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/lookup" || r.Method != "POST" || r.Header.Get("Authorization") != "" {
			t.Error("unexpected business RPC")
		}
		var req BusinessQuery
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req != (BusinessQuery{TenantID: "tenant", UserID: "owner", SessionID: "s", RunID: "r", Type: "entity-detail", Ref: "sku_1"}) {
			t.Errorf("wrong RPC context %+v", req)
		}
		close(started)
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_ = json.NewEncoder(w).Encode(BusinessCard{"Product", "Available", []Field{{"Quantity", "10"}}})
	}))
	defer business.Close()
	b, _ := NewHTTPBusinessRPC(business.URL+"/lookup", business.Client())
	g := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != testSession.Authorization || r.URL.Path != "/v1/agent-api/sessions/s/artifacts/a" {
			t.Error("incorrect resource request")
		}
		_, _ = w.Write([]byte(`{"artifact_id":"a","mime_type":"application/pdf","size_bytes":1024}`))
	}))
	defer g.Close()
	reg, err := New(g.URL, g.Client(), b, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	hydrated := make(chan *UICardPayload, 2)
	if !reg.TrySubmit(t.Context(), stream.ParsedTag{Kind: "card", Type: "entity-detail", Ref: "sku_1"}, testSession, func(p *UICardPayload) { hydrated <- p }) {
		t.Fatal("first slot")
	}
	<-started
	if !reg.TrySubmit(t.Context(), stream.ParsedTag{Kind: "file", Format: "pdf", ID: "a", Title: "Test PDF"}, testSession, func(p *UICardPayload) { hydrated <- p }) {
		t.Fatal("second slot")
	}
	// A text-producing goroutine is free to run; it never waits on the RPC.
	timeout := time.After(2 * time.Second)
	select {
	case c := <-hydrated:
		if c.ComponentType != "pdf" || c.Props["size_bytes"] != int64(1024) || c.Props["access_path"] != "/bff/v1/sessions/s/artifacts/a/access" {
			t.Errorf("unexpected PDF: %+v", c)
		}
	case <-timeout:
		t.Error("PDF blocked by unrelated business RPC")
	}
	close(release)
	if c := <-hydrated; c.ComponentType != "business" || c.Props["title"] != "Product" {
		t.Fatalf("unexpected slow card %+v", c)
	}
}
func TestScopedToolResultAndArtifactMismatch(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	obs, err := telemetry.Init(t.Context(), "bff-stage", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	defer obs.Shutdown(context.Background())
	g := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer owner-access" {
			http.Error(w, "not found", 404)
			return
		}
		switch r.URL.Path {
		case "/v1/agent-api/sessions/s/tool-results/call_42":
			if r.URL.Query().Get("run_id") != "r" {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write([]byte(`{"call_id":"call_42","tool_name":"catalog","result":{"n":9007199254740993,"authorization":"secret","links":["https://files.invalid/?X-Amz-Signature=secret"]}}`))
		case "/v1/agent-api/sessions/s/artifacts/a":
			_, _ = w.Write([]byte(`{"artifact_id":"a","mime_type":"image/svg+xml","size_bytes":123}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer g.Close()
	reg, err := New(g.URL, g.Client(), nil, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	tag := stream.ParsedTag{Kind: "card", Type: "tool_result", Ref: "call_42"}
	session := testSession
	session.AgentID = "card-agent"
	c, err := reg.Enrich(t.Context(), tag, session)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	telemetry.MetricsHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), "lamp_turn_stage_duration_ms_count{agent_id=\"card-agent\",stage=\"7_bff_slot_enrichment\"} 1\n") {
		t.Fatalf("missing slot hydration sample\n%s", w.Body)
	}
	payload, err := json.Marshal(c)
	if err != nil || strings.Contains(string(payload), "secret") || !strings.Contains(string(payload), "9007199254740993") || !strings.Contains(string(payload), "redacted") {
		t.Fatal("unexpected tool rendering", string(payload), err)
	}
	for _, s := range []SessionContext{
		{TenantID: "tenant", UserID: "foreign", SessionID: "s", RunID: "r", Authorization: "Bearer foreign"},
		{TenantID: "tenant", UserID: "owner", SessionID: "sibling", RunID: "r", Authorization: "Bearer owner-access"},
		{TenantID: "tenant", UserID: "owner", SessionID: "s", RunID: "other", Authorization: "Bearer owner-access"},
	} {
		if _, e := reg.Enrich(t.Context(), tag, s); e == nil {
			t.Fatal("unauthorized tool receipt")
		}
	}
	if _, e := reg.Enrich(t.Context(), stream.ParsedTag{Kind: "media", MediaKind: "image", ID: "a"}, testSession); e == nil {
		t.Fatal("SVG accepted as passive image")
	}
}
func TestEnrichmentQueueAndTimeout(t *testing.T) {
	closed := make(chan struct{})
	started := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-closed:
		}
	}))
	defer srv.Close()
	defer close(closed)
	reg, err := New(srv.URL, srv.Client(), nil, Limits{Concurrency: 1, PerEnricher: 1, Queue: 1, Timeout: 150 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	tag := stream.ParsedTag{Kind: "file", ID: "a", Format: "pdf", Title: "Report"}
	results := make(chan *UICardPayload, 2)
	done := func(c *UICardPayload) { results <- c }
	if !reg.TrySubmit(t.Context(), tag, testSession, done) {
		t.Fatal("first slot rejected")
	}
	<-started
	if !reg.TrySubmit(t.Context(), tag, testSession, done) || reg.TrySubmit(t.Context(), tag, testSession, done) {
		t.Fatal("queue bound")
	}
	for range 2 {
		select {
		case c := <-results:
			if !reflect.DeepEqual(c, Fallback(tag)) {
				t.Fatal("missing fallback")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed-out RPC did not release worker")
		}
	}
}
func TestNoRedirectForScopedRPC(t *testing.T) {
	seen := false
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { seen = true }))
	defer target.Close()
	srv := httptest.NewServer(http.RedirectHandler(target.URL, 302))
	defer srv.Close()
	reg, e := New(srv.URL, srv.Client(), nil, Limits{})
	if e != nil {
		t.Fatal(e)
	}
	_, e = reg.Enrich(context.Background(), stream.ParsedTag{Kind: "file", Format: "pdf", ID: "a"}, testSession)
	if e == nil || seen {
		t.Fatal("redirect followed")
	}
}
