package providers

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
)

func signedModelRequest(t *testing.T, point chaos.Point) func() context.Context {
	t.Helper()
	all, err := identity.NewDevelopmentAuthoritiesWithClock(time.Now)
	if err != nil {
		t.Fatal(err)
	}
	auth := all[identity.Gateway]
	g, err := chaos.NewGate(true, auth)
	if err != nil {
		t.Fatal(err)
	}
	scope, err := traffic.ForOwner("drill_model", "drill_user")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := auth.MintChaosToken(identity.ChaosGrant{Compartment: scope, FaultRules: []string{string(point)}}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return func() context.Context {
		ctx, err := g.Admit(t.Context(), scope, raw)
		if err != nil {
			t.Fatal(err)
		}
		return ctx
	}
}

func TestShadow503CannotTripLiveModelCircuit(t *testing.T) {
	cfg := config()
	p := cfg.Endpoints["a"]
	p.FailureThreshold = 1
	cfg.Endpoints["a"] = p
	r, err := NewRegistry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var livePrimary, shadowBackup, wrong atomic.Int32
	primary := scriptedStream{stream: func(ctx context.Context, emit func(ChatDelta) error) error {
		if c, ok := traffic.FromContext(ctx); ok && c.Class == traffic.DrillShadow {
			wrong.Add(1)
		} else {
			livePrimary.Add(1)
		}
		return emit(ChatDelta{Text: "primary"})
	}}
	backup := scriptedStream{stream: func(ctx context.Context, emit func(ChatDelta) error) error {
		if c, ok := traffic.FromContext(ctx); ok && c.Class == traffic.DrillShadow {
			shadowBackup.Add(1)
		} else {
			wrong.Add(1)
		}
		return emit(ChatDelta{Text: "backup"})
	}}
	chat, err := r.ChatFor(DotChat, map[string]ChatProvider{"a": ShadowModelFaults(primary), "b": backup})
	if err != nil {
		t.Fatal(err)
	}
	shadow := signedModelRequest(t, chaos.HTTP503)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 40 {
		ctx := t.Context()
		if i%4 == 0 {
			ctx = shadow()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := chat.Stream(ctx, ChatRequest{}, func(ChatDelta) error { return nil }); err != nil {
				t.Errorf("stream: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if livePrimary.Load() != 30 || shadowBackup.Load() != 10 || wrong.Load() != 0 {
		t.Fatalf("live primary=%d shadow backup=%d misrouted=%d", livePrimary.Load(), shadowBackup.Load(), wrong.Load())
	}
}

func TestShadowPartialOutputNeverFailsOver(t *testing.T) {
	for _, point := range []chaos.Point{chaos.StreamDrop, chaos.StreamStall} {
		t.Run(string(point), func(t *testing.T) {
			r, err := NewRegistry(config())
			if err != nil {
				t.Fatal(err)
			}
			backup := scriptedStream{stream: func(context.Context, func(ChatDelta) error) error {
				t.Fatal("fallback after partial output")
				return nil
			}}
			chat, err := r.ChatFor(DotChat, map[string]ChatProvider{"a": ShadowModelFaults(Loopback{}), "b": backup})
			if err != nil {
				t.Fatal(err)
			}
			got := make([]ChatDelta, 0, 1)
			err = chat.Stream(signedModelRequest(t, point)(), ChatRequest{}, func(d ChatDelta) error { got = append(got, d); return nil })
			if err == nil || len(got) != 1 || point == chaos.StreamDrop && len(got[0].Tools) != 1 || point == chaos.StreamStall && got[0].Text == "" {
				t.Fatalf("deltas=%v err=%v", got, err)
			}
		})
	}
}
