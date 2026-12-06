package gateway

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
)

func TestRealtimeGatewayRejectsPrivateHandshakeDiagnostics(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Diagnostic", "private detail")
		w.Header().Set("Trailer", "X-Upstream-Diagnostic")
		w.Header().Set("Retry-After", "8")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"code":"call_registry_unavailable","message":"private fixture detail"}`)
		w.Header().Set("X-Upstream-Diagnostic", "private detail")
	}))
	defer up.Close()
	keys := &access{signingKey: []byte(strings.Repeat("s", 32))}
	id := newUUID()
	ticket, err := keys.issue(callTicket{Owner: api.Scope{TenantID: "tenant", UserID: "user"}, SessionID: "session", CallID: id, Managed: true, Expires: time.Now().Add(time.Minute).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	edge := service{roles: Roles{Gateway: true}, access: keys, config: Config{RealtimeURL: up.URL}}
	req := httptest.NewRequest(http.MethodGet, "/v1/realtime/calls/"+id+"/ws", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Authorization", "Bearer "+ticket)
	w := httptest.NewRecorder()
	edge.handler(func() bool { return true }).ServeHTTP(w, req)
	res := w.Result()
	defer res.Body.Close()
	var failure fault.Envelope
	if err := json.Unmarshal(w.Body.Bytes(), &failure); err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != 503 || failure.Category != fault.TransientUpstream || failure.Code != "call_registry_unavailable" || res.Header.Get("Retry-After") != "8" ||
		len(failure.TraceID) != 32 || failure.TraceID != res.Header.Get("X-Lamp-Trace-Id") || strings.Contains(w.Body.String(), "private") || res.Header.Get("X-Diagnostic") != "" || len(res.Trailer) != 0 {
		t.Fatal(res.StatusCode, failure, res.Header, res.Trailer)
	}
}

func TestGatewayOversizePublicJSONCarriesBodyFieldAnd413(t *testing.T) {
	h := testAPI(t, Roles{Gateway: true, Harness: true})
	res := requestAPI(t, h, http.MethodPost, "/v1/me/bootstrap", "alice-secret", strings.Repeat(" ", 4097), "", http.StatusRequestEntityTooLarge)
	var e fault.Envelope
	if err := json.Unmarshal(res.Body.Bytes(), &e); err != nil || e.Code != "invalid_request" || e.Field != "body" {
		t.Fatal(res.Body, err)
	}
}
