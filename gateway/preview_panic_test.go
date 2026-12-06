package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/preview"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func TestGatewayWildcardPreviewPanicIsolation(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	s := &service{roles: Roles{Gateway: true}, access: &access{userAuthority: keys[identity.Gateway]}}
	if err = s.initPreview(); err != nil {
		t.Fatal(err)
	}
	s.preview.Tickets = &preview.MemoryTickets{}
	const secret = "private-preview-content"
	s.preview.Authorize = func(ctx context.Context, c identity.Claims) (context.Context, error) {
		if c.PreviewRunID == "authorize" {
			panic(secret + "-auth")
		}
		return ctx, nil
	}
	s.preview.Dial = func(context.Context, identity.Claims) (net.Conn, error) { panic(secret + "-dial") }
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(old)

	bff := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	server := httptest.NewServer(s.handlerWithApp(func() bool { return true }, bff))
	defer server.Close()
	const incomingTrace = "13531353135313531353135313531353"
	for _, run := range []string{"authorize", "dial"} {
		minted, _, err := s.preview.Issue(t.Context(), identity.PreviewGrant{
			Owner: api.Scope{TenantID: "tenant", UserID: "owner"}, SessionID: "session", RunID: run,
			AgentID: api.DefaultAgentID, AgentVersion: 1, SandboxID: "sandbox", Port: 5173,
		})
		if err != nil {
			t.Fatal(err)
		}
		u, _ := url.Parse(minted)
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/bff/v1/"+secret+"?q="+secret, nil)
		req.Host = u.Host
		req.Header.Set("Cookie", "session="+secret)
		req.Header.Set("Traceparent", "00-"+incomingTrace+"-1234123412341234-01")
		req.Header.Set("Baggage", "test="+secret)
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		var diagnostic fault.Envelope
		if err != nil || json.Unmarshal(body, &diagnostic) != nil || resp.StatusCode != 500 || diagnostic.Category != fault.InternalInvariant ||
			diagnostic.TraceID == "" || diagnostic.TraceID == incomingTrace || resp.Header.Get("X-Lamp-Trace-Id") != diagnostic.TraceID || diagnostic.Retryable {
			t.Fatalf("missing isolated response for %s", run)
		}
		record := logs.String()
		if !strings.Contains(record, diagnostic.TraceID) || !strings.Contains(record, "frame_") {
			t.Fatalf("missing matching private incident for %s", run)
		}
		for _, private := range []string{secret, u.Host, incomingTrace} {
			if strings.Contains(string(body), private) || strings.Contains(record, private) {
				t.Fatalf("%s leaked private preview data", run)
			}
		}
	}
	resp, err := server.Client().Get(server.URL + "/bff/v1/session")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || resp.Header.Get("X-Lamp-Trace-Id") != "" {
		t.Fatal("main-origin BFF passed through wildcard guard")
	}
}
