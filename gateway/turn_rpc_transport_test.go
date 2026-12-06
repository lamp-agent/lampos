package gateway

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/providers"
)

func signedTurnGateway(t *testing.T, origin string, authority *identity.Authority) http.Handler {
	t.Helper()
	brain, err := newBrainClient(origin, "", authority)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(brain.client.CloseIdleConnections)
	keys := &access{}
	for _, principal := range []struct{ tenant, token string }{{"tenant-a", "alice-secret"}, {"tenant-b", "bob-secret"}} {
		keys.keys = append(keys.keys, credentials{
			owner:  api.Scope{TenantID: principal.tenant, UserID: "alice"},
			digest: sha256.Sum256([]byte(principal.token)),
		})
	}
	s := &service{access: keys, roles: Roles{Gateway: true}, brain: brain}
	return s.handler(func() bool { return true })
}

func TestGatewayRoutesTurnsToRuntime(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	db := store.NewMemory()
	kernel, err := engine.New(engine.Config{Store: db, Agents: db.AgentRegistry(), Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return providers.Loopback{}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(kernel.Close)
	runtime := &service{roles: Roles{Harness: true}, config: Config{internalOnly: true}, repo: db, kernel: kernel, agents: db.AgentRegistry(), runtimeAuthority: keys[identity.Runtime]}
	backend := httptest.NewServer(runtime.handler(func() bool { return true }))
	defer backend.Close()
	front := signedTurnGateway(t, backend.URL, keys[identity.Gateway])
	const body = `{"text":"hello runtime"}`
	requestAPI(t, front, "POST", "/v1/me/dot/messages", "", body, "", 401)
	reply := requestAPI(t, front, "POST", "/v1/me/dot/messages", "alice-secret", body, "", 200)
	var turn struct {
		SessionID string `json:"session_id"`
	}
	if err := json.Unmarshal(reply.Body.Bytes(), &turn); err != nil || turn.SessionID == "" {
		t.Fatalf("missing runtime session: %s", reply.Body)
	}
	path := "/v1/sessions/" + turn.SessionID + "/turns"
	requestAPI(t, front, "POST", path, "bob-secret", body, "", 404)
	requestAPI(t, front, "POST", "/v1/me/subsessions/"+turn.SessionID+"/messages", "alice-secret", body, "", 403)
	rec := requestAPI(t, front, "POST", path, "alice-secret", body, "text/event-stream", 200)
	if !strings.Contains(rec.Body.String(), "event: turn.completed") {
		t.Fatalf("incomplete stream: %s", rec.Body)
	}
	backend.Close()
	requestAPI(t, front, "POST", path, "alice-secret", body, "", http.StatusServiceUnavailable)
}

func TestGatewayFlushesProgressBeforeCompletionAndCancelsRuntime(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	canceled := make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		_, err := keys[identity.Runtime].VerifyWorkload(raw, identity.Gateway)
		if err != nil || r.URL.Path != brainPrefix+"RunTurn" || r.Header.Get("X-Tenant-ID") != "" || r.Header.Get("Cookie") != "" || r.URL.RawQuery != "" {
			t.Error("unexpected client metadata at runtime")
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		_ = json.NewEncoder(w).Encode(turnFrame{Event: &engine.RuntimeEvent{Type: "turn.started", SessionID: "session"}})
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Errorf("flush: %v", err)
			return
		}
		<-r.Context().Done()
		close(canceled)
	}))
	defer backend.Close()
	front := httptest.NewServer(signedTurnGateway(t, backend.URL, keys[identity.Gateway]))
	defer front.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "POST", front.URL+"/v1/sessions/session/turns?extra=ignored", strings.NewReader(`{"text":"start"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer alice-secret")
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("X-Tenant-ID", "other")
	req.Header.Set("Cookie", "browser=unused")
	resp, err := front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || line != "event: turn.started\n" {
		t.Fatalf("first event: %q, %v", line, err)
	}
	cancel()
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("cancel did not reach runtime")
	}
}

func TestGatewaySSERebuildsMalformedRuntimeFailure(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for _, e := range []engine.RuntimeEvent{
			{Type: "turn.started", SessionID: "session"},
			{Type: "assistant.thinking.delta", SessionID: "session", Text: "public summary"},
			{Type: "tool.result", SessionID: "session", Fault: &fault.Envelope{Message: "private runtime diagnostic"}},
		} {
			_ = json.NewEncoder(w).Encode(turnFrame{Event: &e})
		}
	}))
	defer up.Close()
	front := signedTurnGateway(t, up.URL, keys[identity.Gateway])
	res := requestAPI(t, front, http.MethodPost, "/v1/sessions/session/turns", "alice-secret", `{"text":"start"}`, "text/event-stream", http.StatusOK)
	body := res.Body.String()
	if !strings.Contains(body, "event: assistant.thinking.delta") || !strings.Contains(body, "public summary") ||
		!strings.Contains(body, "event: turn.failed") || !strings.Contains(body, `"code":"internal_error"`) || strings.Contains(body, "private") || strings.Contains(body, "event: tool.result") {
		t.Fatal(body)
	}
}

func TestGatewayOmitsUnknownFieldsInRuntimeFaults(t *testing.T) {
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(turnFrame{Failure: &brainFailure{Code: "invalid_request", Category: fault.ClientInvalid, Status: 422, Field: "private_column"}})
	}))
	defer up.Close()
	front := signedTurnGateway(t, up.URL, keys[identity.Gateway])
	res := requestAPI(t, front, http.MethodPost, "/v1/sessions/session/turns", "alice-secret", `{"text":"start"}`, "", http.StatusUnprocessableEntity)
	var failure fault.Envelope
	if err := json.Unmarshal(res.Body.Bytes(), &failure); err != nil || failure.Code != "invalid_request" || failure.Field != "" {
		t.Fatal(res.Body, err)
	}
}
