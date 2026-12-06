package gateway

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/codemode"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/plugin"
	extstore "github.com/lamp-agent/lampos/pkg/plugin/extension/store"
	"github.com/lamp-agent/lampos/providers"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/structpb"
)

const orderTool = "get_order_status"

type orderAssistant struct{ providers.Loopback }

func (orderAssistant) Stream(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	last := req.Messages[len(req.Messages)-1]
	if last.Role == api.User {
		if slices.ContainsFunc(req.Tools, func(d providers.ToolDefinition) bool { return d.Name == "set_order_status" }) {
			return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "approve-order", Name: "set_order_status", Arguments: `{"id":"large"}`}}, FinishReason: "tool_calls"})
		}
		if len(last.Parts) > 0 && strings.Contains(last.Parts[0].Text, "offline order") {
			return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "outage", Name: orderTool, Arguments: `{"id":"offline"}`}}, FinishReason: "tool_calls"})
		}
		if !slices.ContainsFunc(req.Tools, func(d providers.ToolDefinition) bool { return d.Name == orderTool }) {
			return errors.New("published order tool was not offered")
		}
		return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "read-order", Name: orderTool, Arguments: `{"id":"large"}`}}, FinishReason: "tool_calls"})
	}
	if last.Role != api.Tool || len(last.Parts) == 0 {
		return errors.New("missing order tool result")
	}
	switch last.ToolCallID {
	case "read-order":
		if !strings.Contains(last.Parts[0].Text, "artifact://") || len(last.Parts[0].Text) >= 8192 {
			return errors.New("large order did not produce an artifact")
		}
		return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "order-script", Name: "run_tool_script", Arguments: `{"script":"return tools.get_order_status({id:'small'}).status"}`}}, FinishReason: "tool_calls"})
	case "order-script":
		if !strings.Contains(last.Parts[0].Text, "shipped") {
			return errors.New("code mode lost remote JSON result")
		}
		return emit(providers.ChatDelta{Text: "Your order has shipped.", FinishReason: "stop"})
	}
	return errors.New("unexpected tool response")
}

// The server receives binary protobuf messages using a predeclared business
// method. lamp receives only its serialized descriptor through the public API.
func orderDescriptor(t *testing.T) string {
	t.Helper()
	structFile := protodesc.ToFileDescriptorProto(structpb.File_google_protobuf_struct_proto)
	file := &descriptorpb.FileDescriptorProto{Name: proto.String("orders.proto"), Package: proto.String("orders.v1"), Syntax: proto.String("proto3"), Dependency: []string{structFile.GetName()},
		Service: []*descriptorpb.ServiceDescriptorProto{{Name: proto.String("Orders"), Method: []*descriptorpb.MethodDescriptorProto{{Name: proto.String("GetOrderStatus"), InputType: proto.String(".google.protobuf.Struct"), OutputType: proto.String(".google.protobuf.Struct")}}}}}
	wire, err := proto.Marshal(&descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{structFile, file}})
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(wire)
}

type remoteAppFixture struct {
	handler            http.Handler
	call               func(string, string, string, string, any, int) []byte
	waitStatus         func(string, store.RunStatus) store.Run
	appKey, foreignKey string
	owner              api.Scope
}

// Both transports exercise authenticated publication and durable dispatch.
func newRemoteAppFixture(t *testing.T, ctx context.Context, appID, agent string, runtimeKey *identity.Authority, tools *businessTools, registry harness.ToolRegistry, model providers.ChatProvider) remoteAppFixture {
	t.Helper()
	db := store.NewMemory()
	s := &service{roles: Roles{Gateway: true, Harness: true}, repo: db, runs: db, agents: db.AgentRegistry(), businessTools: tools, workbenchHistory: db, access: &access{}, runtimeAuthority: runtimeKey}
	appKey, foreignKey := strings.Repeat("a", 40), strings.Repeat("b", 40)
	s.config.TenantApps = []TenantAppConfig{{ID: appID, Name: "Orders", APIKeyEnv: "OWN", Allowed: []string{agent}}, {ID: "other-app", Name: "Other", APIKeyEnv: "OTHER", Allowed: []string{agent}}}
	if err := s.initTenantApps(ctx, func(name string) string { return map[string]string{"OWN": appKey, "OTHER": foreignKey}[name] }); err != nil {
		t.Fatal(err)
	}
	js, err := codemode.New(codemode.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	cfg := engine.Config{Store: db, Durable: db, Agents: s.agents, AuthorizeAppAgent: s.authorizeAppAgent, BusinessTools: tools, Tools: registry, Artifacts: artifacts.NewMemoryWithSessions(db), CodeMode: js, Primary: engine.DefaultPrimaryProfile(), Worker: engine.DefaultWorkerProfile(),
		Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }}
	s.configureRunIdentity(&cfg)
	s.plugins = plugin.NewRegistry()
	s.extensions = extstore.NewMemory()
	if err := registerToolPlugins(s.plugins); err != nil {
		t.Fatal(err)
	}
	if err := s.plugins.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.plugins.Close(context.Background()) })
	if err := s.configureToolPlugins(ctx, &cfg); err != nil {
		t.Fatal(err)
	}
	s.kernel, err = engine.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.kernel.Close() })
	mux := http.NewServeMux()
	s.mountInteractiveAPI(mux)
	s.mountPlugins(mux)
	call := func(path, key, user, actor string, body any, status int) []byte {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodPost, agentAPIPrefix+path, bytes.NewReader(raw)).WithContext(ctx)
		r.Header.Set("X-Lamp-App-Key", key)
		r.Header.Set("X-Lamp-User-ID", user)
		r.Header.Set("X-Lamp-Actor-ID", actor)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s: HTTP %d: %s", path, w.Code, w.Body)
		}
		return w.Body.Bytes()
	}
	owner := api.Scope{TenantID: "app." + appID, UserID: "account"}
	waitStatus := func(id string, want store.RunStatus) store.Run {
		t.Helper()
		for {
			r, err := db.GetRun(ctx, owner, id)
			if err != nil {
				t.Fatal(err)
			}
			if r.Status == want {
				return r
			}
			if r.Status != store.RunRunning && r.Status != store.RunQueued && r.Status != store.RunWaitingTimer {
				t.Fatalf("unexpected run status %s: %s", r.Status, r.LastError)
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(5 * time.Millisecond):
			}
		}
	}
	return remoteAppFixture{handler: mux, call: call, waitStatus: waitStatus, appKey: appKey, foreignKey: foreignKey, owner: owner}
}

func TestAppPublishedRemoteGRPCFromDurableHarness(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	const appID, agent, method = "order-app", "orders-agent", "/orders.v1.Orders/GetOrderStatus"
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := "grpc://" + lis.Addr().String() + method
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jwks, err := json.Marshal(map[string]any{"keys": []map[string]string{{"kty": "OKP", "crv": "Ed25519", "kid": "test-runtime", "x": base64.RawURLEncoding.EncodeToString(public), "iss": "spiffe://lamp/svc/runtime"}}})
	if err != nil {
		t.Fatal(err)
	}
	runtimeKey, err := identity.NewAuthority(identity.Runtime, "test-runtime", private, jwks)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := identity.NewRemotePassportVerifier(jwks)
	if err != nil {
		t.Fatal(err)
	}
	var received atomic.Int32
	type observed struct {
		claims  identity.Claims
		key, id string
	}
	wire := make(chan observed, 2)
	server := grpc.NewServer()
	server.RegisterService(&grpc.ServiceDesc{ServiceName: "orders.v1.Orders", HandlerType: (*any)(nil), Methods: []grpc.MethodDesc{{MethodName: "GetOrderStatus", Handler: func(_ any, ctx context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
		var input structpb.Struct
		if err := decode(&input); err != nil {
			return nil, err
		}
		md, _ := metadata.FromIncomingContext(ctx)
		passport := strings.Join(md.Get("x-lamp-agent-passport"), ",")
		claims, err := verifier.VerifyRemotePassport(passport, endpoint, orderTool)
		if err != nil || claims.AppID != appID || claims.ActorID != "speaker" || claims.ActorType != "HUMAN" || claims.UserID != "account" || claims.AgentID != agent || claims.AgentVersion != 2 || len(md.Get("x-lamp-app-key")) != 0 {
			return nil, errors.New("unauthorized order access")
		}
		if _, err := verifier.VerifyRemotePassport(passport, endpoint+"/other", orderTool); err == nil {
			return nil, errors.New("passport accepted for different endpoint")
		}
		if _, err := verifier.VerifyRemotePassport(passport, endpoint, "other_tool"); err == nil {
			return nil, errors.New("passport accepted for different tool")
		}
		id := input.GetFields()["id"].GetStringValue()
		received.Add(1)
		if id == "offline" {
			return nil, status.Error(codes.Unavailable, "downstream unavailable")
		}
		select {
		case wire <- observed{claims, strings.Join(md.Get("x-lamp-idempotency-key"), ","), id}:
		default:
			return nil, errors.New("unexpected replay")
		}
		order := map[string]any{"status": "shipped"}
		if id == "large" {
			order["description"] = strings.Repeat("large order line ", 800)
		}
		return structpb.NewStruct(order)
	}}}}, nil)
	go server.Serve(lis)
	defer server.Stop()
	spec := api.RemoteToolSpec{Name: orderTool, Description: "Look up an order", Type: api.RemoteGRPC, GRPCTarget: lis.Addr().String(), FullMethod: method, DescriptorSetBase64: orderDescriptor(t), ParametersSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}},"required":["id"],"additionalProperties":false}`), SideEffectClass: api.ReadOnly}
	tools, err := newBusinessTools(BusinessToolConfig{Endpoints: []BusinessEndpoint{{URL: endpoint, AllowedApps: []string{appID}, AllowedAgents: []string{agent}, MinimumEffect: api.ReadOnly}}}, runtimeKey, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	defer tools.bridge.Close()
	f := newRemoteAppFixture(t, ctx, appID, agent, runtimeKey, tools, nil, orderAssistant{})
	call, appKey, foreignKey, waitStatus, owner := f.call, f.appKey, f.foreignKey, f.waitStatus, f.owner
	v := registry.Version{SystemPrompt: "Look up orders.", RemoteTools: []api.RemoteToolSpec{spec}, HarnessDefaults: registry.HarnessDefaults{CodeModeEnabled: true}, ToolPolicy: registry.ToolPolicy{AllowedTools: []string{"run_tool_script"}}}
	d := createAgent{ID: agent, Visibility: registry.Public, Archetype: registry.TaskSpecialist, Version: v}
	call("/agents", foreignKey, "publisher", "publisher", d, http.StatusForbidden)
	d.Version = registry.Version{SystemPrompt: "Order assistant."}
	call("/agents", appKey, "publisher", "publisher", d, http.StatusCreated)
	call("/agents/"+agent+"/versions", appKey, "publisher", "publisher", v, http.StatusCreated)
	message := map[string]any{"external_session_key": "order-room", "external_message_id": "incoming", "upsert_session": true, "text": "Where is my order?", "topology": "GROUP"}
	var rec store.IngressReceipt
	if err = json.Unmarshal(call("/agents/"+agent+"/messages", appKey, "account", "speaker", message, http.StatusAccepted), &rec); err != nil || rec.RunID == "" {
		t.Fatal("missing run", err)
	}
	waitStatus(rec.RunID, store.RunCompleted)
	for _, want := range []struct{ id, key string }{{"large", api.ToolIdempotencyKey(rec.RunID, 1, "read-order")}, {"small", store.InnerToolIdempotencyKey(rec.RunID, 2, "order-script", 1)}} {
		select {
		case got := <-wire:
			if got.id != want.id || got.key != want.key || got.claims.Act.RunID != rec.RunID || got.claims.SessionID != rec.SessionID || got.claims.Owner() != owner {
				t.Fatalf("wrong delegated scope or idempotency key for %s", want.id)
			}
		default:
			t.Fatal("missing order RPC")
		}
	}
	// Each failed lookup is retried twice under the same durable operation.
	// The fifth failed RPC opens the shared circuit, blocking the sixth attempt.
	for n := 1; n <= 2; n++ {
		message["external_session_key"], message["external_message_id"], message["text"] = fmt.Sprintf("offline-%d", n), "outage", "Check an offline order."
		var outage store.IngressReceipt
		if err := json.Unmarshal(call("/agents/"+agent+"/messages", appKey, "account", "speaker", message, http.StatusAccepted), &outage); err != nil {
			t.Fatal(err)
		}
		if run := waitStatus(outage.RunID, store.RunFailed); run.LastError != "upstream_unavailable" {
			t.Fatalf("outage returned %s", run.LastError)
		}
	}
	foreign := harness.Session{ID: rec.SessionID, AgentID: agent, AgentVersion: 2, AppID: "other-app", Owner: api.Scope{TenantID: "app.other-app", UserID: "account"}}
	if _, err := tools.Invoke(ctx, foreign, spec, json.RawMessage(`{"id":"private"}`), api.ToolIdempotencyKey(rec.RunID, 1, "x")); !errors.Is(err, api.ErrForbidden) || received.Load() != 7 {
		t.Fatal("foreign app contacted protected endpoint", err)
	}
	// The current blueprint now proposes a mutation on the same endpoint.
	// It must request approval before dispatch. An open circuit proves that it
	// never left the runtime, so no second human reconciliation is necessary.
	write := spec
	write.Name, write.SideEffectClass = "set_order_status", api.ExternalMutation
	call("/agents/"+agent+"/versions", appKey, "publisher", "publisher", registry.Version{SystemPrompt: "Manage orders.", RemoteTools: []api.RemoteToolSpec{write}}, http.StatusCreated)
	message["external_session_key"], message["external_message_id"], message["text"] = "updates-room", "change", "Update the order."
	if err = json.Unmarshal(call("/agents/"+agent+"/messages", appKey, "account", "speaker", message, http.StatusAccepted), &rec); err != nil {
		t.Fatal(err)
	}
	paused := waitStatus(rec.RunID, store.RunWaitingApproval)
	// This GROUP turn came from a speaker other than the owner, so the
	// stronger IFC warning must take precedence over ordinary approval.
	if paused.Interaction == nil || paused.Interaction.RiskReason != api.IFCIntentReason || !paused.TaintState.IsTainted || received.Load() != 7 {
		t.Fatal("non-owner group mutation was not gated by IFC before dispatch")
	}
	decision := store.InteractionDecision{InteractionID: paused.Interaction.InteractionID, CallID: paused.Interaction.CallID, Decision: store.Approve}
	call("/runs/"+rec.RunID+"/hitl", appKey, "account", "speaker", decision, http.StatusOK)
	if run := waitStatus(rec.RunID, store.RunFailed); run.LastError != "upstream_unavailable" {
		t.Fatalf("circuit refusal returned %s", run.LastError)
	}
	if received.Load() != 7 {
		t.Fatal("open circuit allowed an approved mutation through")
	}
}

func TestRemoteGrantRequiresScopedCredentialsAndMinimumEffect(t *testing.T) {
	const endpoint = "https://orders.example.test/orders"
	cfg, err := Load(strings.NewReader(fmt.Sprintf(`listen: "127.0.0.1:8080"
remote_tools:
  endpoints:
    - url: %q
      allowed_app_ids: [orders]
      allowed_agent_ids: [order-agent]
      untrusted_output: true
      secrets: {HMAC: ORDER_HMAC, AUTH: ORDER_AUTH}
`, endpoint)), func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	b, err := newBusinessTools(cfg.RemoteTooling, nil, func(string) string { t.Fatal("policy check materialized a secret"); return "" })
	if err != nil {
		t.Fatal(err)
	}
	defer b.bridge.Close()
	s := harness.Session{AgentID: "order-agent", AppID: "orders", Owner: api.Scope{TenantID: "app.orders", UserID: "owner"}}
	spec := api.RemoteToolSpec{Type: api.RemoteHTTP, Name: "update_order", Description: "Update order", ParametersSchema: json.RawMessage(`{"type":"object"}`), EndpointURL: endpoint, SigningSecret: "HMAC", Headers: map[string]string{"Authorization": "secret:AUTH"}, SideEffectClass: api.ExternalMutation}
	service := service{businessTools: b}
	if b.Allows(s, spec) || !errors.Is(service.validateRemotePublication(s.Owner, s.AgentID, []api.RemoteToolSpec{spec}), api.ErrForbidden) {
		t.Fatal("blueprint downgraded deployment output policy")
	}
	spec.UntrustedOutput = true
	if err := service.validateRemotePublication(s.Owner, s.AgentID, []api.RemoteToolSpec{spec}); err != nil {
		t.Fatal(err)
	}
	if !b.Allows(s, spec) {
		t.Fatal("configured mutation denied")
	}
	for _, effect := range []api.SideEffectClass{api.Idempotent, api.ReadOnly} {
		v := spec
		v.SideEffectClass = effect
		if b.Allows(s, v) {
			t.Fatalf("blueprint downgraded deployment minimum to %s", effect)
		}
	}
	for _, ref := range []string{"UNBOUND", "ORDER_HMAC"} {
		v := spec
		v.SigningSecret = ref
		if b.Allows(s, v) {
			t.Fatal("unbound signing alias allowed")
		}
	}
	for _, scope := range []harness.Session{{AgentID: "other", AppID: s.AppID, Owner: s.Owner}, {AgentID: s.AgentID, Owner: s.Owner}, {AgentID: s.AgentID, AppID: "other", Owner: s.Owner}, {AgentID: s.AgentID, AppID: s.AppID, Owner: api.Scope{TenantID: "other", UserID: "owner"}}} {
		if b.Allows(scope, spec) {
			t.Fatal("incorrect execution scope allowed")
		}
	}
	for header, value := range map[string]string{"X-API-Key": "literal", "X-Service-Password": "literal", "X-Region": "Bearer literal", "X-HTTP-Method-Override": "DELETE"} {
		v := spec
		v.Headers = map[string]string{header: value}
		if api.ValidateRemoteToolSpec(v) == nil {
			t.Fatalf("unsafe %s header accepted", header)
		}
	}
}
