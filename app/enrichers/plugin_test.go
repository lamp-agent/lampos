package enrichers_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/app/enrichers"
	"github.com/lamp-agent/lampos/app/stream"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/structpb"
)

type partnerCard struct {
	plugin.Base
	kind    string
	closed  atomic.Bool
	release chan struct{}
}

func (p *partnerCard) Init(_ context.Context, c plugin.HostContext) error {
	var cfg struct {
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(c.Config, &cfg); err != nil {
		return err
	}
	p.kind = cfg.Kind
	return nil
}
func (p *partnerCard) CardType() string            { return p.kind }
func (p *partnerCard) Close(context.Context) error { p.closed.Store(true); return nil }
func (p *partnerCard) Enrich(_ context.Context, t stream.ParsedTag, s enrichers.SessionContext) (*enrichers.UICardPayload, error) {
	if s.Authorization != "" || s.AgentID != "helper" {
		return nil, errors.New("incorrect authority")
	}
	switch t.Ref {
	case "panic":
		panic("boom")
	case "timeout":
		<-p.release
	case "marshal":
		return &enrichers.UICardPayload{ComponentType: "business", Props: map[string]any{"v": panicJSON{}}}, nil
	}
	return &enrichers.UICardPayload{ComponentType: "business", Props: map[string]any{"title": t.Ref, "api_key": "secret", "text": "Bearer private"}}, nil
}

type panicJSON struct{}

func (panicJSON) MarshalJSON() ([]byte, error) { panic("boom") }

func sampleSession() enrichers.SessionContext {
	return enrichers.SessionContext{AgentID: "helper", AppID: "shop", TenantID: "app.shop", ActorID: "alex", ActorType: "HUMAN", SessionID: "room", UserID: "group", RunID: "run", Authorization: "Bearer access"}
}
func TestCompiledCardPluginIsolation(t *testing.T) {
	p := &partnerCard{Base: plugin.Base{Name: "partner.orders", Slot: plugin.SlotBFFEnricher, Schema: json.RawMessage(`{"type":"object","required":["kind"],"properties":{"kind":{"type":"string"}}}`)}, release: make(chan struct{})}
	var _ enrichers.BFFEnricherPlugin = p
	reg := plugin.NewRegistry()
	if err := reg.Register(p, json.RawMessage(`{"kind":7}`)); err == nil {
		t.Fatal("invalid schema accepted")
	}
	if err := reg.Register(p, json.RawMessage(`{"kind":"order"}`), plugin.WithFailurePolicy(plugin.FailOpen), plugin.WithTimeout(100*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	cards, err := enrichers.Open(t.Context(), "http://localhost", nil, nil, enrichers.Limits{}, enrichers.Options{Plugins: reg})
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range []string{"panic", "marshal", "timeout", "ok"} {
		ch := make(chan *enrichers.UICardPayload, 1)
		if !cards.TrySubmit(t.Context(), stream.ParsedTag{Kind: "card", Type: "order", Ref: ref}, sampleSession(), func(c *enrichers.UICardPayload) { ch <- c }) {
			t.Fatal("slot rejected")
		}
		select {
		case c := <-ch:
			if ref != "ok" && c.ComponentType != "fallback" {
				t.Fatal("missing fallback")
			}
			if ref == "ok" && (c.Props["title"] != "ok" || c.Props["text"] != "[redacted]" || c.Props["api_key"] != nil) {
				t.Fatalf("invalid plugin card %+v", c)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("plugin blocked hydration")
		}
	}
	close(p.release)
	if err := cards.Close(t.Context()); err != nil || !p.closed.Load() {
		t.Fatalf("plugin close: %v", err)
	}
}

func TestRuntimeEnricherBoundToAppAndSession(t *testing.T) {
	var calls atomic.Int32
	var mode atomic.Int32
	biz := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var q enrichers.BusinessQuery
		if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&q) != nil || q.AgentID != "helper" || q.AppID != "shop" || q.ActorID != "alex" || q.ActorType != "HUMAN" || q.Ref != "sku" || q.SessionID != "room" || r.Header.Get("Authorization") != "" || r.Header.Get("Baggage") != "" {
			t.Error("bad remote business query")
		}
		fmt.Fprint(w, `{"name":"Order #1","key":"Bearer private"}`)
	}))
	defer biz.Close()
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RequestURI() != "/v1/agent-api/plugins/cards?session_id=room&card_type=order" || r.Header.Get("Authorization") != "Bearer access" {
			t.Error("bad authority")
		}
		switch mode.Load() {
		case 0:
			fmt.Fprint(w, `{"enrichers":[]}`)
		case 1:
			fmt.Fprint(w, `{"enrichers":[{"tag":"lamp-card","type":"HTTP_WEBHOOK","destination":"orders","card_type":"order","transform":"({title: input.name, description: input.key})"}]}`)
		case 2:
			w.WriteHeader(http.StatusForbidden)
		case 3:
			fmt.Fprint(w, `{"enrichers":[{"tag":"lamp-card","type":"HTTP_WEBHOOK","destination":"other","card_type":"order"}]}`)
		}
	}))
	defer gw.Close()
	cards, err := enrichers.Open(t.Context(), gw.URL, gw.Client(), nil, enrichers.Limits{}, enrichers.Options{Destinations: []enrichers.Destination{{ID: "orders", Type: api.RemoteHTTP, AppID: "shop", URL: biz.URL}}})
	if err != nil {
		t.Fatal(err)
	}
	defer cards.Close(t.Context())
	tag := stream.ParsedTag{Kind: "card", Type: "order", Ref: "sku"}
	for _, row := range []struct {
		mode      int32
		other, ok bool
	}{{0, false, false}, {1, false, true}, {1, true, false}, {2, false, false}, {3, false, false}, {0, false, false}} {
		mode.Store(row.mode)
		s := sampleSession()
		if row.other {
			s.AppID = "foreign"
			s.TenantID = "app.foreign"
		}
		c, err := cards.Enrich(t.Context(), tag, s)
		if row.ok {
			if err != nil || c == nil || c.Props["title"] != "Order #1" || c.Props["description"] != "[redacted]" {
				t.Fatalf("installed card: %+v, %v", c, err)
			}
		} else if err == nil || c != nil {
			t.Fatal("unexpected routing")
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("remote lookups: %d", calls.Load())
	}
}

func TestRuntimeEnricherGRPC(t *testing.T) {
	server := grpc.NewServer()
	server.RegisterService(&grpc.ServiceDesc{ServiceName: "partner.Cards", HandlerType: (*interface{})(nil), Methods: []grpc.MethodDesc{{MethodName: "Lookup", Handler: func(_ any, ctx context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
		var in structpb.Struct
		md, _ := metadata.FromIncomingContext(ctx)
		if err := decode(&in); err != nil || in.Fields["ref"].GetStringValue() != "A1" || in.Fields["agent_id"].GetStringValue() != "helper" || len(md.Get("authorization")) > 0 {
			t.Error("invalid gRPC request")
		}
		return structpb.NewStruct(map[string]any{"title": "Detail via gRPC"})
	}}}}, struct{}{})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go server.Serve(listener)
	defer server.Stop()
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"enrichers":[{"tag":"lamp-card","card_type":"order","destination":"orders","type":"GRPC_DYNAMIC"}]}`)
	}))
	defer gw.Close()
	cards, err := enrichers.Open(t.Context(), gw.URL, gw.Client(), nil, enrichers.Limits{}, enrichers.Options{Destinations: []enrichers.Destination{{ID: "orders", Type: api.RemoteGRPC, AgentID: "helper", TenantID: "personal", URL: "http://" + listener.Addr().String(), Method: "/partner.Cards/Lookup"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer cards.Close(t.Context())
	ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer private"))
	s := enrichers.SessionContext{TenantID: "personal", UserID: "owner", SessionID: "one", Authorization: "Bearer session", AgentID: "helper"}
	tag := stream.ParsedTag{Kind: "card", Type: "order", Ref: "A1"}
	c, err := cards.Enrich(ctx, tag, s)
	if err != nil || c == nil || c.Props["title"] != "Detail via gRPC" {
		t.Fatalf("gRPC plugin: %+v, %v", c, err)
	}
	s.AgentID = "other"
	if _, err = cards.Enrich(ctx, tag, s); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("unscoped personal card")
	}
}

func TestInvalidCardDestination(t *testing.T) {
	for _, addr := range []string{"http://cards.example", "https://cards.example/x?proof=private", "https://user:pass@cards.example"} {
		_, err := enrichers.Open(t.Context(), "http://localhost", nil, nil, enrichers.Limits{}, enrichers.Options{Destinations: []enrichers.Destination{{ID: "orders", Type: api.RemoteHTTP, URL: addr, AppID: "shop"}}})
		if err == nil || strings.Contains(err.Error(), "private") {
			t.Fatal("invalid destination accepted or disclosed")
		}
	}
}
