package remote

import (
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
)

func TestDefconRejectsApprovedBusinessWriteAtRemoteDispatch(t *testing.T) {
	ctl, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(ctl)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restore)
	if err = ctl.Override(t.Context(), defcon.SafeReadonly); err != nil {
		t.Fatal(err)
	}
	var hits atomic.Int32
	spy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { hits.Add(1); w.Write([]byte(`{"ok":true}`)) }))
	defer spy.Close()
	b, err := New(Config{AllowedEndpoints: []string{spy.URL}, ResolveSecret: func(string, string) (string, bool) { return "secret", true }})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	s := httpTool(spy.URL)
	for _, effect := range []api.SideEffectClass{api.Idempotent, api.ExternalMutation} {
		s.SideEffectClass = effect
		if _, err = b.Invoke(t.Context(), s, []byte(`{}`), passport, key); err == nil || fault.Classify(err).HTTPStatus() != 429 {
			t.Fatal(effect, err)
		}
	}
	if hits.Load() != 0 {
		t.Fatal("mutating hook opened socket")
	}
	s.SideEffectClass = api.ReadOnly
	if _, err = b.Invoke(t.Context(), s, []byte(`{}`), passport, key); err != nil || hits.Load() != 1 {
		t.Fatal("authorized read", hits.Load(), err)
	}
}

func TestDefconBlocksGrpcMutationAfterCredentialResolution(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	svc := &healthService{}
	healthpb.RegisterHealthServer(srv, svc)
	reflection.Register(srv)
	go srv.Serve(l)
	defer srv.Stop()
	ctl, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(ctl)
	if err != nil {
		t.Fatal(err)
	}
	defer restore()
	raw := []byte(`{"service":"order"}`)
	spec := api.RemoteToolSpec{Type: api.RemoteGRPC, Name: "fixture", Description: "fixture", ParametersSchema: []byte(`{"type":"object"}`), SideEffectClass: api.ExternalMutation, GRPCTarget: l.Addr().String(), FullMethod: "grpc.health.v1.Health/Check", Headers: map[string]string{"Authorization": "secret:AUTH"}}
	target := "grpc://" + spec.GRPCTarget + "/" + spec.FullMethod
	b, err := New(Config{AllowedEndpoints: []string{target}, ResolveSecret: func(string, string) (string, bool) {
		if err := ctl.Override(t.Context(), defcon.SafeReadonly); err != nil {
			t.Fatal(err)
		}
		return "service-credential", true
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if _, err = b.Invoke(t.Context(), spec, raw, passport, key); err == nil || fault.Classify(err).HTTPStatus() != 429 || svc.calls.Load() != 0 {
		t.Fatal("late override missed", err, svc.calls.Load())
	}
}
