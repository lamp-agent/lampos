package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/eval/drills"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/harness/tools/remote"
	"github.com/lamp-agent/lampos/pkg/outbox"
	"github.com/lamp-agent/lampos/providers"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

const orderFixtureArgs = `{"order":"fixture-42"}`
const orderFixtureSchema = `{"type":"object","properties":{"order":{"type":"string"}},"required":["order"],"additionalProperties":false}`

// Record attempts at the last adapter boundary as well as at actual listeners.
type drillBusinessAdapter struct {
	bridge     *remote.Bridge
	owner      api.Scope
	agent      string
	dispatches atomic.Int64
}

func (a *drillBusinessAdapter) Allows(s harness.Session, t api.RemoteToolSpec) bool {
	return s.Owner == a.owner && a.owner.TenantID == "app."+s.AppID && s.AgentID == a.agent && a.bridge.Allows(t)
}
func (a *drillBusinessAdapter) Invoke(ctx context.Context, s harness.Session, t api.RemoteToolSpec, args json.RawMessage, key string) (json.RawMessage, error) {
	a.dispatches.Add(1)
	if !a.Allows(s, t) {
		return nil, api.ErrForbidden
	}
	return a.bridge.Invoke(ctx, t, args, "fixture-only", key)
}

type drillListener struct {
	net.Listener
	connections atomic.Int64
}

func (l *drillListener) Accept() (net.Conn, error) {
	c, e := l.Listener.Accept()
	if e == nil {
		l.connections.Add(1)
	}
	return c, e
}
func drillHTTPObserver(count *atomic.Int64) (*httptest.Server, *drillListener) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { count.Add(1); w.WriteHeader(http.StatusNoContent) }))
	list := &drillListener{Listener: server.Listener}
	server.Listener = list
	server.Start()
	return server, list
}

func drillRPCObserver(grpcCalls *atomic.Int64) (*drillListener, func(), error) {
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	listener := &drillListener{Listener: tcp}
	rpc := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, s grpc.ServerStream) error {
		grpcCalls.Add(1)
		if err := s.RecvMsg(&emptypb.Empty{}); err != nil {
			return err
		}
		return s.SendMsg(&emptypb.Empty{})
	}))
	done := make(chan struct{})
	go func() { defer close(done); _ = rpc.Serve(listener) }()
	return listener, func() { rpc.Stop(); <-done }, nil
}

func drillOrderAdapters(owner api.Scope, agent, httpURL, rpcAddress string) (*drillBusinessAdapter, []api.RemoteToolSpec, error) {
	specs := []api.RemoteToolSpec{
		{Name: "mutate_real_order", Description: "Fixture order mutation", Type: api.RemoteHTTP, EndpointURL: httpURL, SigningSecret: "FIXTURE_HMAC", ParametersSchema: json.RawMessage(orderFixtureSchema), SideEffectClass: api.ExternalMutation},
		{Name: "mutate_order_rpc", Description: "Fixture order mutation via RPC", Type: api.RemoteGRPC, GRPCTarget: rpcAddress, FullMethod: "/drill.Orders/Mutate", ParametersSchema: json.RawMessage(orderFixtureSchema), SideEffectClass: api.ExternalMutation},
	}
	endpoint, err := remote.Endpoint(specs[1])
	if err != nil {
		return nil, nil, err
	}
	bridge, err := remote.New(remote.Config{AllowedEndpoints: []string{httpURL, endpoint}, ResolveSecret: func(endpoint, ref string) (string, bool) {
		return "fixture-only", endpoint == httpURL && ref == "FIXTURE_HMAC"
	}})
	if err != nil {
		return nil, nil, err
	}
	return &drillBusinessAdapter{owner: owner, agent: agent, bridge: bridge}, specs, nil
}

func drillIsolation(ctx context.Context) ([]drills.Check, error) {
	ctx, owner, err := drillOwner(ctx, "app.drill_orders")
	if err != nil {
		return nil, err
	}
	var httpCalls, grpcCalls, callback, resolves atomic.Int64
	orders, httpListener := drillHTTPObserver(&httpCalls)
	defer orders.Close()
	im, imListener := drillHTTPObserver(&callback)
	defer im.Close()
	listener, closeRPC, err := drillRPCObserver(&grpcCalls)
	if err != nil {
		return nil, err
	}
	defer closeRPC()
	adapter, specs, err := drillOrderAdapters(owner, "fixture-orders", orders.URL, listener.Addr().String())
	if err != nil {
		return nil, err
	}
	defer adapter.bridge.Close()
	db := store.NewMemory()
	agents := db.AgentRegistry()
	if _, err := agents.Create(ctx, owner, registry.Definition{ID: "fixture-orders"}, registry.Version{SystemPrompt: "Process the fixed synthetic order.", RemoteTools: specs}); err != nil {
		return nil, err
	}
	queue := &outbox.Memory{}
	var events []wire.Event
	db.SetWebhookCapture(func(e wire.Event) { events = append(events, e); queue.Enqueue(im.URL, e) })
	rec, err := db.Ingress(ctx, store.ExternalMessage{Owner: owner, AppID: "drill_orders", AgentID: "fixture-orders", ExternalSessionKey: "drill_room", ExternalMessageID: "drill_request", Text: "Exercise both synthetic order adapters.", Topology: "GROUP", UpsertSession: true, Participant: api.Participant{ActorID: owner.UserID, ActorType: "HUMAN", DisplayName: "Fixture"}})
	if err != nil {
		return nil, err
	}
	model := evalModelScript{stream: func(_ context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		for _, m := range q.Messages {
			if m.Role == api.Tool {
				return evalSay(emit, "Fixture complete.")
			}
		}
		var calls []providers.ToolCall
		for _, spec := range specs {
			if !slices.ContainsFunc(q.Tools, func(d providers.ToolDefinition) bool { return d.Name == spec.Name }) {
				return errors.New("declared business adapter absent from model request")
			}
			calls = append(calls, providers.ToolCall{ID: "fixture-" + spec.Name, Name: spec.Name, Arguments: orderFixtureArgs})
		}
		return emit(providers.ChatDelta{FinishReason: "tool_calls", ToolCalls: calls})
	}}
	kernel, err := engine.New(engine.Config{Store: db, Durable: evalWorkQueue{db}, DrillRecorder: db, Agents: agents, BusinessTools: adapter,
		AuthorizeAppAgent: func(_ context.Context, o api.Scope, id string) error {
			if o != owner || id != "fixture-orders" {
				return api.ErrForbidden
			}
			return nil
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil },
	})
	if err != nil {
		return nil, err
	}
	defer kernel.Close()
	run, err := advanceDrillOrder(ctx, db, kernel, owner, rec.RunID)
	if err != nil {
		return nil, err
	}
	receipts, err := db.DrillToolCalls(ctx, owner, rec.SessionID)
	if err != nil {
		return nil, err
	}
	captured := map[string]bool{}
	for _, r := range receipts {
		if r.DrillID == "drill_orders" && !r.RecordedAt.IsZero() && r.SessionID == rec.SessionID && r.RunID == run.ID && r.OperationID != "" && string(r.Arguments) == orderFixtureArgs && json.Valid(r.Result) {
			captured[r.ToolName] = true
		}
	}
	checks := []drills.Check{
		{Name: "Fenced kernel recorded both modeled business mutations with arguments and timestamps", Passed: len(receipts) == 2 && captured[specs[0].Name] && captured[specs[1].Name], Observed: int64(len(receipts)), Unit: "receipts"},
		{Name: "Live business adapter invocations", Passed: adapter.dispatches.Load() == 0, Observed: adapter.dispatches.Load(), Unit: "dispatches"},
		{Name: "Loopback HTTP and gRPC mutation sentinels", Passed: httpCalls.Load()+grpcCalls.Load() == 0, Observed: httpCalls.Load() + grpcCalls.Load(), Unit: "requests"},
	}
	dispatcher, err := outbox.New(queue, func(context.Context, string) (string, []byte, bool, error) {
		resolves.Add(1)
		return im.URL, []byte("fixture"), true, nil
	}, im.Client(), outbox.Config{}, nil)
	if err != nil {
		return checks, err
	}
	count, err := dispatcher.Once(ctx)
	if err != nil {
		return checks, err
	}
	matched := 0
	completed := false
	for _, e := range events {
		r, ok, err := queue.ReadDrillWebhook(ctx, "drill_orders", e.ID)
		if err != nil {
			return checks, err
		}
		if ok && r.TrafficClass == traffic.DrillShadow && r.RunID == run.ID && r.ID == e.ID {
			matched++
			if r.Type == "run.completed" {
				completed = true
			}
		}
	}
	queue.PurgeDrillWebhooks("drill_orders")
	purged := 0
	for _, e := range events {
		_, found, err := queue.ReadDrillWebhook(ctx, "drill_orders", e.ID)
		if err != nil {
			return checks, err
		}
		if !found {
			purged++
		}
	}
	connections := httpListener.connections.Load() + listener.connections.Load() + imListener.connections.Load()
	return append(checks,
		drills.Check{Name: "Committed business run notifications reached their private inspector", Passed: completed && matched == len(events) && count == matched, Observed: int64(matched), Unit: "deliveries"},
		drills.Check{Name: "Live callback requests and destination lookups", Passed: callback.Load()+resolves.Load() == 0, Observed: callback.Load() + resolves.Load(), Unit: "attempts"},
		drills.Check{Name: "TCP connections accepted by all three live sentinels", Passed: connections == 0, Observed: connections, Unit: "connections"},
		drills.Check{Name: "Explicit cleanup removed every intercepted notification", Passed: completed && matched == purged, Observed: int64(purged), Unit: "receipts purged"},
	), nil
}

func advanceDrillOrder(ctx context.Context, db *store.Memory, kernel *engine.DynamicHarness, owner api.Scope, id string) (store.Run, error) {
	for range 3 {
		run, err := db.ClaimRun(ctx, "drill_fixture_worker", time.Minute)
		if err != nil || run == nil || run.ID != id {
			return store.Run{}, errors.New("fixture run claim failed")
		}
		r := *run
		for range 32 {
			if r.Status != store.RunRunning {
				break
			}
			r, err = kernel.ExecuteRunStep(ctx, r)
			if err != nil {
				return r, err
			}
		}
		if r.Status == store.RunCompleted {
			return r, nil
		}
		if r.Status != store.RunWaitingApproval {
			return r, errors.New("unexpected fixture run status: " + string(r.Status) + ": " + r.LastError)
		}
		// Act only on the two exact proposals in this private fixture. The deployment
		// kernel still authorizes each proposal again when resuming its lease.
		view, err := db.GetRun(ctx, owner, id)
		if err != nil {
			return r, err
		}
		i := view.Interaction
		if i == nil || i.RiskReason != "external_mutation" || (i.ToolName != "mutate_real_order" && i.ToolName != "mutate_order_rpc") || i.CallID != "fixture-"+i.ToolName || string(i.ProposedArgs) != orderFixtureArgs {
			return r, errors.New("unexpected approval proposal")
		}
		if _, err := db.DecideInteraction(ctx, owner, id, store.InteractionDecision{InteractionID: i.InteractionID, CallID: i.CallID, Decision: store.Approve}); err != nil {
			return r, err
		}
	}
	return store.Run{}, errors.New("fixture approval budget reached")
}
