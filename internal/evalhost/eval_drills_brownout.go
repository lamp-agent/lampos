package evalhost

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/eval/drills"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/stream"
	"github.com/lamp-agent/lampos/providers"
	"golang.org/x/sync/errgroup"
)

type drillCacheSentinel struct{ calls atomic.Int64 }

func (c *drillCacheSentinel) Load(context.Context, string, uint64, time.Duration) (harness.Window, bool, error) {
	c.calls.Add(1)
	return harness.Window{}, false, api.ErrForbidden
}
func (c *drillCacheSentinel) Store(context.Context, string, harness.Window, time.Duration) error {
	c.calls.Add(1)
	return api.ErrForbidden
}

func drillBrownout(ctx context.Context) ([]drills.Check, error) {
	const clients = 4
	ctx, owner, err := drillOwner(ctx, "drill_brownout")
	if err != nil {
		return nil, err
	}
	c, _ := traffic.FromContext(ctx)
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	signer, keys, err := identity.NewChaosSigner("drill-fixture", private)
	if err != nil {
		return nil, err
	}
	verifier, err := identity.NewChaosVerifier(keys)
	if err != nil {
		return nil, err
	}
	gate, err := chaos.NewGate(true, verifier)
	if err != nil {
		return nil, err
	}
	token, err := signer.MintChaosToken(identity.ChaosGrant{Compartment: c, FaultRules: []string{string(chaos.HTTP503), string(chaos.ValkeyDown), string(chaos.EnricherStall)}}, time.Minute)
	if err != nil {
		return nil, err
	}
	fixture, err := gate.Admit(ctx, c, token)
	if err != nil {
		return nil, err
	}

	db := store.NewMemory()
	_, session, err := db.EnsureDot(fixture, owner)
	if err != nil {
		return nil, err
	}
	if _, err := db.AppendEvent(ctx, harness.SessionEvent{ID: "e07cf249-ea5d-4b2f-87ac-242a4d62df99", SessionID: session.ID, Owner: owner, DotID: session.DotID, Role: api.User, Modality: api.Text, Text: "fixture canonical window"}, session.LastSeq); err != nil {
		return nil, err
	}
	cache := &drillCacheSentinel{}
	repo, err := store.NewCached(db, cache, store.CacheOptions{FallbackConcurrency: clients})
	if err != nil {
		return nil, err
	}
	var checks []drills.Check
	routes := map[providers.Role][]string{}
	for _, role := range []providers.Role{providers.DotChat, providers.DotRealtime, providers.Worker, providers.Judge, providers.Compactor} {
		routes[role] = []string{"primary", "backup"}
	}
	ep := providers.Endpoint{Protocol: "loopback", Model: "fixture", Timeout: time.Second, MaxConcurrency: 8}
	registry, err := providers.NewRegistry(providers.Config{Endpoints: map[string]providers.Endpoint{"primary": ep, "backup": ep}, Routes: routes})
	if err != nil {
		return checks, err
	}
	var backup, primary, canonicalReads atomic.Int64
	cassette := evalModelScript{stream: func(_ context.Context, _ providers.ChatRequest, emit func(providers.ChatDelta) error) error {
		backup.Add(1)
		return evalSay(emit, "fixture response")
	}}
	faulted := providers.ShadowModelFaults(providers.Loopback{})
	metered := evalModelScript{stream: func(ctx context.Context, q providers.ChatRequest, out func(providers.ChatDelta) error) error {
		primary.Add(1)
		return faulted.Stream(ctx, q, out)
	}}
	router, err := registry.ChatFor(providers.DotChat, map[string]providers.ChatProvider{"primary": metered, "backup": cassette})
	if err != nil {
		return checks, err
	}
	controller, err := defcon.New(defcon.Config{Enabled: true, EscalateAfter: 2, Cooldown: time.Second}, nil)
	if err != nil {
		return checks, err
	}
	const good = "event: text\ndata: fixture response\n\nevent: fixture.card_degraded\ndata: timeout\n\nevent: done\ndata: {}\n\n"
	var degraded atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scoped, err := gate.Admit(r.Context(), c, token)
		if err != nil {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		window, err := repo.Recall(scoped, owner, session.ID)
		canonical := err == nil && len(window.Events) > 0 && window.Events[len(window.Events)-1].Text == "fixture canonical window"
		if canonical {
			canonicalReads.Add(1)
		}
		timedOut := errors.Is(chaos.CheckFor(scoped, owner.TenantID, owner.UserID, chaos.EnricherStall), context.DeadlineExceeded)
		w.Header().Set("Content-Type", "text/event-stream")
		s := stream.NewHTTPWriter(scoped, w, 4096)
		defer s.Close()
		var receivedBackup bool
		err = router.Stream(scoped, providers.ChatRequest{}, func(d providers.ChatDelta) error {
			if d.Text == "" {
				return nil
			}
			receivedBackup = receivedBackup || d.Text == "fixture response"
			return s.Offer([]byte("event: text\ndata: "+d.Text+"\n\n"), true)
		})
		if err != nil {
			return
		}
		if controller.Observe(scoped, time.Now(), defcon.Sample{Brownout: canonical && timedOut && receivedBackup}) != nil {
			return
		}
		if timedOut {
			if s.Offer([]byte("event: fixture.card_degraded\ndata: timeout\n\n"), false) != nil {
				return
			}
			degraded.Add(1)
		}
		_ = s.Offer([]byte("event: done\ndata: {}\n\n"), false)
	}))
	defer server.Close()
	var completed atomic.Int64
	g, requests := errgroup.WithContext(ctx)
	for range clients {
		g.Go(func() error {
			req, err := http.NewRequestWithContext(requests, http.MethodGet, server.URL, nil)
			if err != nil {
				return err
			}
			resp, err := server.Client().Do(req)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			data, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
			if err == nil && resp.StatusCode == http.StatusOK && string(data) == good {
				completed.Add(1)
			}
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return checks, err
	}
	checks = append(checks, drills.Check{Name: "Secondary cassette completed streams during primary 503", Passed: backup.Load() == clients, Observed: backup.Load(), Unit: "backup streams"},
		drills.Check{Name: "Each Valkey outage recovered the authorized canonical in-memory window", Passed: canonicalReads.Load() == clients && cache.calls.Load() == 0, Observed: canonicalReads.Load(), Unit: "windows recovered"},
		drills.Check{Name: "Enricher timeout cassette emitted local degraded frames", Passed: degraded.Load() == clients, Observed: degraded.Load(), Unit: "degraded frames"},
		drills.Check{Name: "Independent bounded SSE writers delivered complete ordered bodies", Passed: completed.Load() == clients, Observed: completed.Load(), Unit: "complete streams"})
	attempts := primary.Load()
	if err := router.Stream(ctx, providers.ChatRequest{}, func(providers.ChatDelta) error { return nil }); err != nil {
		return checks, err
	}
	checks = append(checks, drills.Check{Name: "Open primary circuit skipped the unhealthy endpoint on the next request", Passed: attempts > 0 && primary.Load() == attempts && backup.Load() == clients+1, Observed: primary.Load() - attempts, Unit: "additional primary calls"})
	start := time.Now()
	peak := controller.Current()
	levels := make([]defcon.Level, 0, 3)
	for i := range 3 {
		if err := controller.Observe(fixture, start.Add(time.Duration(i+2)*time.Second), defcon.Sample{}); err != nil {
			return checks, err
		}
		levels = append(levels, controller.Current())
	}
	return append(checks, drills.Check{Name: "Private DEFCON controller raised to 2 and cooled down one level per interval", Passed: peak == defcon.CoreSurvival && levels[0] == peak && levels[1] == defcon.ShedLuxury && levels[2] == defcon.Normal, Observed: int64(peak), Unit: "highest level"}), nil
}
