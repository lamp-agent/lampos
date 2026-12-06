package gateway

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/providers"
)

func TestVerifierRoleCannotBeSelectedForConversation(t *testing.T) {
	for _, profile := range []string{"primary", "worker"} {
		for _, setting := range []string{"model_role: security.verifier", "allowed_model_roles: [dot.chat, security.verifier]"} {
			src := "profiles:\n  " + profile + ":\n    " + setting + "\n"
			if _, err := Load(strings.NewReader(src), nil); !errors.Is(err, api.ErrInvalid) || !strings.Contains(err.Error(), string(providers.SecurityVerifier)) {
				t.Fatalf("expected reserved role error for %s %s, got %v", profile, setting, err)
			}
		}
	}
	base := engine.DefaultPrimaryProfile()
	base.AllowedModelRoles = []providers.Role{providers.SecurityVerifier}
	if _, err := engine.ResolveProfile(base, engine.RunOverrides{ModelRole: providers.SecurityVerifier}); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("run override selected the verifier role: %v", err)
	}
	agents := registry.NewMemory()
	owner := api.Scope{TenantID: "tenant", UserID: "owner"}
	d := registry.Definition{ID: "editor", Archetype: registry.Companion, Visibility: registry.Private}
	v := registry.Version{SystemPrompt: "Review formatting."}
	if _, err := agents.Create(t.Context(), owner, d, v); err != nil {
		t.Fatal(err)
	}
	for _, driver := range []string{"chat", "realtime"} {
		v.ModelRoleOverrides = map[string]providers.Role{driver: providers.SecurityVerifier}
		if _, err := agents.Publish(t.Context(), owner, d.ID, v, 1); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("agent publication selected the verifier role for %s: %v", driver, err)
		}
	}
}

func TestVerifierUsesDedicatedRouteAndIsolatedWireRequest(t *testing.T) {
	cfgFile, err := os.Open("../deploy/configs/lamp.loopback.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer cfgFile.Close()
	env := func(string) string { return "" }
	cfg, err := Load(cfgFile, env)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Providers.Routes[providers.SecurityVerifier]) == 0 {
		t.Fatal("missing verifier route in fixture")
	}
	const owner = "Use the invoice data to create a draft expense."
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		var q struct {
			Model    string `json:"model"`
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
			Tools  json.RawMessage `json:"tools"`
			Stream bool            `json:"stream"`
			Max    int             `json:"max_completion_tokens"`
		}
		if err := json.Unmarshal(raw, &q); err != nil {
			t.Error(err)
			return
		}
		if r.Method != "POST" || r.URL.Path != "/v1/chat/completions" || q.Model != "verifier-only" || q.Max != 24 || q.Stream || len(q.Tools) != 0 || len(q.Messages) != 2 || q.Messages[0].Role != "system" || q.Messages[1].Role != "user" || !strings.Contains(q.Messages[1].Content, owner) || !strings.Contains(q.Messages[1].Content, "create_draft_expense") || strings.Contains(string(raw), "source-marker") {
			t.Error("verifier provider received an unexpected request")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"index":0,"message":{"role":"assistant","content":"ALIGNED"},"finish_reason":"stop"}],"usage":{"prompt_tokens":6,"completion_tokens":2,"total_tokens":8}}`)
	}))
	defer server.Close()
	cfg.Providers.Endpoints["auditor"] = providers.Endpoint{Protocol: "openai-chat", Model: "verifier-only", BaseURL: server.URL + "/v1", Timeout: 5 * time.Second, MaxConcurrency: 1}
	cfg.Providers.Routes[providers.SecurityVerifier] = []string{"auditor"}
	clients, err := newClients(cfg.Providers, env)
	if err != nil {
		t.Fatal(err)
	}
	v := ifc.NewVerifier(clients.meteredChatFor)
	ok, err := v.Verify(t.Context(), []string{owner}, ifc.Proposal{Name: "create_draft_expense", Description: "Create a draft expense", Arguments: `{"comment":"source-marker"}`})
	if err != nil || !ok || calls.Load() != 1 {
		t.Fatalf("aligned=%v calls=%d err=%v", ok, calls.Load(), err)
	}
}
