package remote

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
)

var key = api.ToolIdempotencyKey("test-run", 1, "call-1")

const passport = "test-signed-passport"

func httpTool(raw string) api.RemoteToolSpec {
	return api.RemoteToolSpec{Type: api.RemoteHTTP, Name: "order_status", Description: "Fetch order status", ParametersSchema: json.RawMessage(`{"type":"object"}`), SigningSecret: "SIGNER", EndpointURL: raw, SideEffectClass: api.ReadOnly}
}

func TestHTTPExactSignedRequestAndRedirectIsolation(t *testing.T) {
	const secret = "fixture-signing-secret"
	raw := json.RawMessage(`{"order":"42","customer":"中文"}`)
	var calls, escaped atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { escaped.Add(1) }))
	defer other.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write(body)
		if err != nil || string(body) != string(raw) || r.Method != "POST" || r.Header.Get("X-Lamp-Signature-256") != "sha256="+hex.EncodeToString(mac.Sum(nil)) ||
			r.Header.Get("X-Lamp-Agent-Passport") != passport || r.Header.Get("X-Lamp-Idempotency-Key") != key || r.Header.Get("Authorization") != "Bearer fixture" {
			t.Error("invalid downstream request")
		}
		if calls.Add(1) > 1 {
			http.Redirect(w, r, other.URL+"/private", http.StatusTemporaryRedirect)
			return
		}
		_, _ = io.WriteString(w, `{"status":"ready"}`)
	}))
	defer server.Close()
	target := server.URL + "/orders"
	b, err := New(Config{AllowedEndpoints: []string{target}, ResolveSecret: func(endpoint, ref string) (string, bool) {
		if endpoint != target {
			return "", false
		}
		switch ref {
		case "SIGNER":
			return secret, true
		case "AUTH":
			return "Bearer fixture", true
		default:
			return "", false
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	spec := httpTool(target)
	spec.Headers = map[string]string{"Authorization": "secret:AUTH"}
	out, err := b.Invoke(t.Context(), spec, raw, passport, key)
	if err != nil || string(out) != `{"status":"ready"}` {
		t.Fatalf("JSON response %s, %v", out, err)
	}
	if _, err := b.Invoke(t.Context(), spec, raw, passport, key); err == nil {
		t.Fatal("redirect accepted")
	}
	for _, dest := range []string{server.URL + "/other", other.URL + "/orders", server.URL + "/orders?to=private", target + "/../orders"} {
		m := spec
		m.EndpointURL = dest
		if _, err = b.Invoke(t.Context(), m, raw, passport, key); err == nil {
			t.Fatal("unexpected destination accepted")
		}
	}
	for _, header := range []string{"X-Lamp-Agent-Passport", "Host", "Idempotency-Key", "Authorization"} {
		m := spec
		m.Headers = map[string]string{header: "attacker"}
		if _, err = b.Invoke(t.Context(), m, raw, passport, key); err == nil {
			t.Fatalf("spoofed %s", header)
		}
	}
	if calls.Load() != 2 || escaped.Load() != 0 {
		t.Fatal("unexpected network call")
	}
}

type healthService struct {
	healthpb.UnimplementedHealthServer
	calls       atomic.Int32
	unavailable atomic.Bool
}

func (s *healthService) Check(ctx context.Context, in *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	s.calls.Add(1)
	md, _ := metadata.FromIncomingContext(ctx)
	if in.Service != "order" || strings.Join(md.Get("x-lamp-agent-passport"), ",") != passport || strings.Join(md.Get("x-lamp-idempotency-key"), ",") != key || len(md.Get("private")) != 0 || strings.Join(md.Get("authorization"), ",") != "service-credential" {
		return nil, status.Error(codes.InvalidArgument, "unexpected argument or metadata")
	}
	if s.unavailable.Load() {
		return nil, status.Error(codes.Unavailable, "private diagnostic")
	}
	return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
}

func TestDynamicGRPCDescriptorReflectionAndBreaker(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	svc := &healthService{}
	healthpb.RegisterHealthServer(srv, svc)
	reflection.Register(srv)
	go srv.Serve(listener)
	defer srv.Stop()
	set := descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{protodesc.ToFileDescriptorProto(healthpb.File_grpc_health_v1_health_proto)}}
	wire, err := proto.Marshal(&set)
	if err != nil {
		t.Fatal(err)
	}
	raw := json.RawMessage(`{"service":"order"}`)
	invalidDescriptor := api.RemoteToolSpec{Type: api.RemoteGRPC, FullMethod: "grpc.health.v1.Health/Watch", DescriptorSetBase64: base64.StdEncoding.EncodeToString(wire)}
	if err := ValidateDescriptor(invalidDescriptor); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("published streaming method", err)
	}
	invalidDescriptor.FullMethod = "grpc.health.v1.Health/Missing"
	if err := ValidateDescriptor(invalidDescriptor); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("published missing method", err)
	}
	for _, desc := range []string{base64.StdEncoding.EncodeToString(wire), ""} {
		spec := api.RemoteToolSpec{Type: api.RemoteGRPC, Name: "health", Description: "Fetch serving status", ParametersSchema: json.RawMessage(`{"type":"object"}`), SideEffectClass: api.ReadOnly,
			GRPCTarget: listener.Addr().String(), FullMethod: "grpc.health.v1.Health/Check", DescriptorSetBase64: desc}
		spec.Headers = map[string]string{"Authorization": "secret:RPC_AUTH"}
		target := "grpc://" + listener.Addr().String() + "/" + spec.FullMethod
		b, err := New(Config{AllowedEndpoints: []string{target}, FailureThreshold: 2, Cooldown: time.Minute, ResolveSecret: func(endpoint, ref string) (string, bool) {
			return "service-credential", endpoint == target && ref == "RPC_AUTH"
		}})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()
		ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("private", "do-not-forward"))
		out, err := b.Invoke(ctx, spec, raw, passport, key)
		var result struct{ Status string }
		if err != nil || json.Unmarshal(out, &result) != nil || result.Status != "SERVING" {
			t.Fatalf("response %s: %v", out, err)
		}
		n := svc.calls.Load()
		if _, err = b.Invoke(ctx, spec, json.RawMessage(`{"unknown":"order"}`), passport, key); !errors.Is(err, api.ErrInvalid) || n != svc.calls.Load() {
			t.Fatal("invalid fields reached the server")
		}
		wrong := spec
		wrong.FullMethod = "grpc.health.v1.Health/Watch"
		if _, err = b.Invoke(ctx, wrong, raw, passport, key); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("method not in allowlist", err)
		}
		svc.unavailable.Store(true)
		for range 2 {
			if _, err = b.Invoke(ctx, spec, raw, passport, key); err == nil || strings.Contains(err.Error(), "private diagnostic") || errors.Is(err, api.ErrToolNotDispatched) {
				t.Fatal("unexpected downstream error", err)
			}
		}
		if _, err = b.Invoke(ctx, spec, raw, passport, key); !errors.Is(err, ErrCircuitOpen) || !errors.Is(err, api.ErrToolNotDispatched) || svc.calls.Load() != n+2 {
			t.Fatal("breaker did not short-circuit", err)
		}
		e := b.endpoints[target]
		e.breaker.mu.Lock()
		e.breaker.openUntil = time.Now().Add(-time.Second)
		e.breaker.mu.Unlock()
		svc.unavailable.Store(false)
		for range 2 {
			if _, err = b.Invoke(ctx, spec, raw, passport, key); err != nil {
				t.Fatal("probe/healthy call", err)
			}
		}
	}
}

func TestRemoteConcurrencyAndCancellationIsolation(t *testing.T) {
	active := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			close(active)
			select {
			case <-r.Context().Done():
			case <-release:
			}
			return
		}
		_, _ = io.WriteString(w, `{"fast":true}`)
	}))
	defer server.Close()
	defer close(release)
	slow, fast := server.URL+"/slow", server.URL+"/fast"
	b, err := New(Config{AllowedEndpoints: []string{slow, fast}, MaxConcurrent: 2, PerEndpoint: 1,
		FailureThreshold: 1, ResolveSecret: func(string, string) (string, bool) { return "test", true }})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := b.Invoke(ctx, httpTool(slow), json.RawMessage("{}"), passport, key); done <- err }()
	select {
	case <-active:
	case <-time.After(3 * time.Second):
		t.Fatal("slow request did not start")
	}
	if _, err := b.Invoke(t.Context(), httpTool(slow), json.RawMessage("{}"), passport, key); !errors.Is(err, ErrBusy) {
		t.Fatal("per-endpoint cap", err)
	}
	if _, err := b.Invoke(t.Context(), httpTool(fast), json.RawMessage("{}"), passport, key); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if !b.endpoints[slow].breaker.openUntil.IsZero() {
		t.Fatal("user cancellation tripped circuit")
	}
}

func TestUnpublishedReflectionDoesNotMarkExternalRPCUncertain(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	svc := &healthService{}
	healthpb.RegisterHealthServer(srv, svc)
	go srv.Serve(listener)
	defer srv.Stop()
	spec := api.RemoteToolSpec{Type: api.RemoteGRPC, Name: "health", Description: "health", ParametersSchema: json.RawMessage(`{"type":"object"}`), SideEffectClass: api.ExternalMutation,
		GRPCTarget: listener.Addr().String(), FullMethod: "grpc.health.v1.Health/Check"}
	target := "grpc://" + spec.GRPCTarget + "/" + spec.FullMethod
	b, err := New(Config{AllowedEndpoints: []string{target}})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if _, err = b.Invoke(t.Context(), spec, json.RawMessage(`{"service":"order"}`), passport, key); !errors.Is(err, api.ErrToolNotDispatched) || svc.calls.Load() != 0 {
		t.Fatal("reflection failure was confused with a business RPC", err)
	}
}

func TestValidateDeploymentEndpoints(t *testing.T) {
	for _, target := range []string{"http://orders.example/get", "grpc://orders.example:443/pkg.Service/Check", "https://user@example.org/x",
		"https://api.example.org/internal/../orders", "https://api.example.org/x?key=token", "grpcs://example.org:443/"} {
		if _, err := New(Config{AllowedEndpoints: []string{target}}); err == nil {
			t.Fatalf("accepted invalid deployment endpoint %s", target)
		}
	}
	b, err := New(Config{AllowedEndpoints: []string{"https://orders.example/get", "grpcs://orders.example:443/pkg.Service/Check"}})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
}
