package providers

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/plugin"
)

func config() Config {
	c := Config{
		Endpoints: map[string]Endpoint{},
		Routes:    map[Role][]string{},
	}
	for _, id := range []string{"a", "b"} {
		c.Endpoints[id] = Endpoint{
			Protocol: "loopback", Model: "fixture", Timeout: time.Second, MaxConcurrency: 1,
		}
	}
	for _, role := range roles {
		c.Routes[role] = []string{"a", "b"}
	}
	return c
}

func TestRoutes(t *testing.T) {
	input := config()
	registry, err := NewRegistry(input)
	if err != nil {
		t.Fatal(err)
	}
	input.Routes[Judge][0] = "changed"
	onlyBackup := func(target Target) bool {
		return target.Name == "b"
	}
	noneAvailable := func(Target) bool {
		return false
	}

	for _, role := range roles {
		first, err := registry.Resolve(role, nil)
		if err != nil || first.Name != "a" {
			t.Fatal(role, first, err)
		}
		backup, err := registry.Resolve(role, onlyBackup)
		if err != nil || backup.Name != "b" {
			t.Fatal(role, backup, err)
		}
		_, err = registry.Resolve(role, noneAvailable)
		if !errors.Is(err, ErrUnavailable) {
			t.Fatal(role, err)
		}
	}
}

func TestRegisterNativeModelsAndOptionalRouterRoles(t *testing.T) {
	cfg := config()
	cfg.SmartRouting.Enabled = true
	if _, err := NewRegistry(cfg); err == nil {
		t.Fatal("enabled router accepted a missing economy route")
	}
	for _, protocol := range []string{"anthropic", "anthropic-messages", "gemini", "google-gemini", "gemini-embeddings", "ollama", "openai-responses"} {
		cfg.Endpoints[protocol] = Endpoint{Protocol: protocol, Model: "fixture", BaseURL: "http://127.0.0.1", Timeout: time.Second, MaxConcurrency: 1}
	}
	cfg.Routes[Economy] = []string{"ollama"}
	cfg.Routes[Frontier] = []string{"anthropic", "anthropic-messages", "gemini", "google-gemini", "openai-responses"}
	cfg.Routes[MemoryEmbedding] = []string{"gemini-embeddings"}
	models, err := RegisterModels(plugin.NewRegistry(), cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, role := range []Role{Economy, Frontier} {
		for _, name := range cfg.Routes[role] {
			if models.Chat[name] == nil {
				t.Errorf("no chat adapter for %s", name)
			}
		}
		if _, err := models.Registry.ChatFor(role, models.Chat); err != nil {
			t.Fatal(err)
		}
	}
	if models.Embedding["gemini-embeddings"] == nil {
		t.Fatal("no Gemini embedding adapter")
	}
	if _, err := models.Registry.EmbeddingFor(models.Embedding); err != nil {
		t.Fatal(err)
	}
}

func TestUserSimulatorRouteIsOptionalAndValidated(t *testing.T) {
	c := config()
	r, err := NewRegistry(c)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Resolve(UserSim, nil); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	c.Routes[UserSim] = []string{"b"}
	r, err = NewRegistry(c)
	if err != nil {
		t.Fatal(err)
	}
	target, err := r.Resolve(UserSim, nil)
	if err != nil || target.Name != "b" {
		t.Fatal(target, err)
	}
	c.Routes[UserSim] = nil
	if _, err := NewRegistry(c); err == nil {
		t.Fatal("accepted empty explicitly configured user simulator route")
	}
}

func TestSecurityVerifierHasAnIndependentChatRoute(t *testing.T) {
	c := config()
	reg, err := NewRegistry(c)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Resolve(SecurityVerifier, nil); !errors.Is(err, ErrUnavailable) {
		t.Fatal("missing verifier route fell back to ordinary chat")
	}
	c.Routes[SecurityVerifier] = []string{"b"}
	reg, err = NewRegistry(c)
	if err != nil {
		t.Fatal(err)
	}
	if target, err := reg.Resolve(SecurityVerifier, nil); err != nil || target.Name != "b" {
		t.Fatal(target, err)
	}
	c.Endpoints["vector"] = Endpoint{Protocol: "openai-embeddings", Model: "embedding", BaseURL: "https://example.org/v1", Timeout: time.Second, MaxConcurrency: 1}
	for _, targets := range [][]string{nil, {"vector"}, {"missing"}, {"b", "b"}} {
		c.Routes[SecurityVerifier] = targets
		if _, err := NewRegistry(c); err == nil {
			t.Fatalf("accepted invalid verifier route %v", targets)
		}
	}
}

func TestRejectConfig(t *testing.T) {
	mutations := map[string]func(Config){
		"missing": func(c Config) {
			delete(c.Routes, DotChat)
		},
		"unknown": func(c Config) {
			c.Routes["new"] = []string{"a"}
		},
		"duplicate": func(c Config) {
			c.Routes[Judge] = []string{"a", "a"}
		},
		"dangling": func(c Config) {
			c.Routes[Worker] = []string{"missing"}
		},
		"protocol": func(c Config) {
			e := c.Endpoints["a"]
			e.Protocol = "openai-chat"
			e.BaseURL = "http://localhost/v1"
			c.Endpoints["a"] = e
		},
		"credential": func(c Config) {
			e := c.Endpoints["a"]
			e.APIKeyEnv = "not-a-name"
			c.Endpoints["a"] = e
		},
		"limit": func(c Config) {
			e := c.Endpoints["a"]
			e.MaxConcurrency = 0
			c.Endpoints["a"] = e
		},
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			c := config()
			mutate(c)
			_, err := NewRegistry(c)
			if err == nil {
				t.Fatal("accepted invalid config")
			}
		})
	}
}

func TestLoopback(t *testing.T) {
	ctx := context.Background()
	p := Loopback{}
	q := ChatRequest{Messages: []Message{{Role: api.User, Parts: []Part{{Text: "hello"}}}}}
	r, err := p.Complete(ctx, q)
	if err != nil || len(r.Message.Parts) != 1 || r.Message.Parts[0].Text != "hello" {
		t.Fatal(r, err)
	}
	stop := errors.New("stop")
	err = p.Stream(ctx, q, func(ChatDelta) error {
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}

	s, err := p.Open(ctx, RealtimeOptions{Mode: Voice})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	err = s.Send(ctx, RealtimeEvent{Kind: VideoFrame})
	if err == nil {
		t.Fatal("video on voice call")
	}
	err = s.Send(ctx, RealtimeEvent{Kind: Interrupt})
	if err != nil {
		t.Fatal(err)
	}
	event, err := s.Receive(ctx)
	if err != nil || event.Kind != Interrupt {
		t.Fatal(event, err)
	}

	got := make(chan error, 1)
	go func() {
		_, err := s.Receive(ctx)
		got <- err
	}()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-got:
		if err != io.EOF {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked reader")
	}
}
