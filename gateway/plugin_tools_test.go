package gateway

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
	"github.com/lamp-agent/lampos/providers"
)

type extensionAssistant struct {
	providers.Loopback
	expected  atomic.Bool
	projected atomic.Int32
}

func (a *extensionAssistant) Stream(_ context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	last := r.Messages[len(r.Messages)-1]
	if last.Role == api.User {
		found := slices.ContainsFunc(r.Tools, func(d providers.ToolDefinition) bool { return d.Name == orderTool })
		if found != a.expected.Load() {
			return errors.New("wrong installed tool set")
		}
		if found {
			return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "status", Name: orderTool, Arguments: `{"id":"42"}`}}, FinishReason: "tool_calls"})
		}
		return emit(providers.ChatDelta{Text: "No order tool.", FinishReason: "stop"})
	}
	if last.Role != api.Tool || len(last.Parts) == 0 || !strings.Contains(last.Parts[0].Text, "order_label") || !strings.Contains(last.Parts[0].Text, "shipped") || strings.Contains(last.Parts[0].Text, "omitted-field") {
		return errors.New("model did not receive the projected result")
	}
	a.projected.Add(1)
	return emit(providers.ChatDelta{Text: `<lamp-card type="order" ref="42"/>`, FinishReason: "stop"})
}

// The gateway, authenticated app, registry, engine and session stay alive
// across all three runs. Only a manifest installation changes the catalog.
func TestPluginInstallNextTurnAndRevoke(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	const appID, agent, secret = "orders", "orders-agent", "fixture-only-signing-reference-value"
	received := make(chan string, 1)
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		args, err := io.ReadAll(r.Body)
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write(args)
		if err != nil || r.Method != "POST" || string(args) != `{"id":"42"}` || r.Header.Get("X-Lamp-App-Key") != "" || r.Header.Get("X-Lamp-Agent-Passport") == "" || r.Header.Get("X-Lamp-Signature-256") != "sha256="+hex.EncodeToString(mac.Sum(nil)) {
			t.Error("unexpected extension transport")
			w.WriteHeader(403)
			return
		}
		select {
		case received <- r.Header.Get("X-Lamp-Idempotency-Key"):
		default:
			t.Error("duplicate extension call")
		}
		_, _ = io.WriteString(w, `{"status":"shipped","detail":"omitted-field"}`)
	}))
	defer remote.Close()
	keys, err := identity.NewDevelopmentAuthorities()
	if err != nil {
		t.Fatal(err)
	}
	rt := keys[identity.Runtime]
	tools, err := newBusinessTools(BusinessToolConfig{Endpoints: []BusinessEndpoint{{URL: remote.URL, AllowedApps: []string{appID}, AllowedAgents: []string{agent}, MinimumEffect: api.ReadOnly, UntrustedOutput: true, Secrets: map[string]string{"ORDERS": "ORDER_HMAC"}}}}, rt, func(k string) string {
		if k == "ORDER_HMAC" {
			return secret
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tools.bridge.Close()
	model := new(extensionAssistant)
	f := newRemoteAppFixture(t, ctx, appID, agent, rt, tools, nil, model)
	f.call("/agents", f.appKey, "publisher", "publisher", createAgent{ID: agent, Visibility: registry.Public, Archetype: registry.TaskSpecialist, Version: registry.Version{SystemPrompt: "Look up orders."}}, 201)
	request := func(method, path, key, actor string, manifest *extension.Manifest, status int) []byte {
		t.Helper()
		var body []byte
		if manifest != nil {
			body, err = json.Marshal(manifest)
			if err != nil {
				t.Fatal(err)
			}
		}
		r := httptest.NewRequest(method, pluginPrefix+path, bytes.NewReader(body)).WithContext(ctx)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("X-Lamp-App-Key", key)
		r.Header.Set("X-Lamp-User-ID", "account")
		r.Header.Set("X-Lamp-Actor-ID", actor)
		w := httptest.NewRecorder()
		f.handler.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s %s: %d, want %d: %s", method, path, w.Code, status, w.Body.String())
		}
		return w.Body.Bytes()
	}
	turn := func(id string, want bool) store.IngressReceipt {
		t.Helper()
		model.expected.Store(want)
		msg := map[string]any{"external_session_key": "orders-room", "external_message_id": id, "upsert_session": true, "text": "Order 42", "topology": "GROUP"}
		var rec store.IngressReceipt
		if err := json.Unmarshal(f.call("/agents/"+agent+"/messages", f.appKey, "account", "speaker", msg, 202), &rec); err != nil || rec.RunID == "" {
			t.Fatal("missing run", err)
		}
		f.waitStatus(rec.RunID, store.RunCompleted)
		return rec
	}
	first := turn("before", false)
	m := extension.Manifest{ID: "order-lookup", Version: "1.0.0", Tools: []extension.Tool{{RemoteToolSpec: api.RemoteToolSpec{
		Type: api.RemoteHTTP, Name: orderTool, EndpointURL: remote.URL, Description: "Read one order", ParametersSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}},"required":["id"],"additionalProperties":false}`), SigningSecret: "ORDERS", SideEffectClass: api.ReadOnly,
	}, Transform: "({order_label: input.status})"}}, Enrichers: []extension.Enricher{{Tag: "lamp-card", CardType: "order", Destination: "orders", Type: api.RemoteHTTP}}}
	const install = "/install?app_id=" + appID
	request("POST", install, f.foreignKey, "publisher", &m, 403)
	m.Tools[0].EndpointURL = remote.URL + "/not-granted"
	request("POST", install, f.appKey, "publisher", &m, 403)
	m.Tools[0].EndpointURL = remote.URL
	m.Tools[0].Name = "load_skills"
	request("POST", install, f.appKey, "publisher", &m, 400)
	m.Tools[0].Name = orderTool
	request("POST", install, f.appKey, "publisher", &m, 200)
	duplicate := m.Tools[0].RemoteToolSpec
	duplicate.UntrustedOutput = true
	f.call("/agents/"+agent+"/versions", f.appKey, "publisher", "publisher", registry.Version{SystemPrompt: "Order tool", RemoteTools: []api.RemoteToolSpec{duplicate}}, 409)
	inventory := string(request("GET", "?app_id="+appID, f.appKey, "speaker", nil, 200))
	if !strings.Contains(inventory, m.ID) || strings.Contains(inventory, remote.URL) || strings.Contains(inventory, "input.status") || strings.Contains(inventory, "ORDERS") {
		t.Fatal("unexpected extension inventory")
	}
	second := turn("installed", true)
	if second.SessionID != first.SessionID || model.projected.Load() != 1 {
		t.Fatal("session continuity or transformed reply missing")
	}
	select {
	case key := <-received:
		if key != api.ToolIdempotencyKey(second.RunID, 1, "status") {
			t.Fatal("wrong dispatch key")
		}
	default:
		t.Fatal("no outbound HTTP call")
	}
	cardPath := "/cards?session_id=" + second.SessionID + "&card_type=order"
	request("GET", cardPath, f.appKey, "other-participant", nil, 403)
	request("GET", "/cards?session_id="+second.SessionID, f.appKey, "speaker", nil, 400)
	unrelated := request("GET", "/cards?session_id="+second.SessionID+"&card_type=unrelated", f.appKey, "speaker", nil, 200)
	if strings.Contains(string(unrelated), "destination") {
		t.Fatal("unrelated card binding returned")
	}
	var response struct {
		Enrichers []extension.Enricher `json:"enrichers"`
	}
	if err := json.Unmarshal(request("GET", cardPath, f.appKey, "speaker", nil, 200), &response); err != nil || !slices.Equal(response.Enrichers, m.Enrichers) {
		t.Fatal("missing scoped card", err)
	}
	request("DELETE", "/"+m.ID+"?app_id="+appID, f.foreignKey, "publisher", nil, 403)
	request("DELETE", "/"+m.ID+"?app_id="+appID, f.appKey, "publisher", nil, 200)
	if last := turn("removed", false); last.SessionID != first.SessionID || model.projected.Load() != 1 || len(received) != 0 {
		t.Fatal("unexpected post-removal dispatch")
	}
	if err := json.Unmarshal(request("GET", cardPath, f.appKey, "speaker", nil, 200), &response); err != nil || len(response.Enrichers) != 0 {
		t.Fatal("removed card retained", err)
	}
	// A tool proposal and human decision must refer to the same immutable
	// binding even when the new version uses the same tool name and schema.
	m.Tools[0].SideEffectClass = api.ExternalMutation
	request("POST", install, f.appKey, "publisher", &m, 200)
	model.expected.Store(true)
	var rec store.IngressReceipt
	msg := map[string]any{"external_session_key": "orders-room", "external_message_id": "update", "upsert_session": true, "text": "Update order 42", "topology": "GROUP"}
	if err := json.Unmarshal(f.call("/agents/"+agent+"/messages", f.appKey, "account", "speaker", msg, 202), &rec); err != nil {
		t.Fatal(err)
	}
	paused := f.waitStatus(rec.RunID, store.RunWaitingApproval)
	if paused.Interaction == nil || paused.Interaction.RiskReason != api.IFCIntentReason || len(received) != 0 {
		t.Fatal("mutation did not stop at IFC")
	}
	m.Version = "1.0.1"
	m.Tools[0].Transform = "({new_label: input.status})"
	request("POST", install, f.appKey, "publisher", &m, 200)
	decision := store.InteractionDecision{InteractionID: paused.Interaction.InteractionID, CallID: paused.Interaction.CallID, Decision: store.Approve}
	f.call("/runs/"+rec.RunID+"/hitl", f.appKey, "account", "speaker", decision, 200)
	f.waitStatus(rec.RunID, store.RunFailed)
	if len(received) != 0 {
		t.Fatal("stale human approval dispatched a replacement package")
	}
}
