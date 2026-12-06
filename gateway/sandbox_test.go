package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/skills"
)

const sandboxTestToken = "unit-only-controller-credential"

func TestConfiguredSandboxBoundaries(t *testing.T) {
	t.Setenv("LAMP_SANDBOX_URL", "")
	t.Setenv("LAMP_SANDBOX_TOKEN", "")
	if s, err := configuredSandbox(); err != nil || s != nil {
		t.Fatalf("unexpected default controller: %T %v", s, err)
	}
	for _, u := range []string{"file:///tmp/run", "https://user:pw@example.org/run", "https://example.org/run?secret=leak", "/run"} {
		t.Setenv("LAMP_SANDBOX_URL", u)
		if _, err := configuredSandbox(); err == nil || strings.Contains(err.Error(), "leak") {
			t.Fatal("bad URL accepted or exposed", err)
		}
	}
	t.Setenv("LAMP_SANDBOX_URL", "http://127.0.0.1/run")
	if _, err := configuredSandbox(); err == nil {
		t.Fatal("accepted missing controller credential")
	}
}

func TestControllerReceivesOwnedScript(t *testing.T) {
	owner := api.Scope{TenantID: "t", UserID: "u"}
	ctx := harness.WithToolSession(context.Background(), harness.Session{AgentID: api.DefaultAgentID, AgentVersion: 1, ID: "session", Kind: harness.Task, Owner: owner})
	script := skills.ScriptRequest{Skill: "render", Path: "scripts/render.py", BundleDigest: skillbundle.Digest([]byte("fixture")), Source: "print(input())", Args: []string{"a b"}, Stdin: json.RawMessage(`{"id":7}`)}
	controller := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer "+sandboxTestToken {
			t.Error("incorrect controller method or authentication")
		}
		var packet struct {
			Owner map[string]string `json:"owner"`
			skills.ScriptRequest
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || strings.Contains(string(body), script.Source) || strings.Contains(string(body), `"source"`) {
			t.Error("controller received script source")
			http.Error(w, "invalid test request", http.StatusBadRequest)
			return
		}
		if err := json.Unmarshal(body, &packet); err != nil || packet.Owner["tenant_id"] != owner.TenantID ||
			packet.Owner["user_id"] != owner.UserID || packet.Skill != script.Skill || packet.Path != script.Path ||
			packet.BundleDigest != script.BundleDigest || len(packet.Args) != 1 || packet.Args[0] != "a b" || string(packet.Stdin) != `{"id":7}` {
			t.Error("invalid execution request", err)
		}
		_, _ = io.WriteString(w, `{"result":{"saved":true},"diagnostics":"internal details"}`)
	}))
	defer controller.Close()
	t.Setenv("LAMP_SANDBOX_URL", controller.URL)
	t.Setenv("LAMP_SANDBOX_TOKEN", sandboxTestToken)
	s, err := configuredSandbox()
	if err != nil {
		t.Fatal(err)
	}
	result, err := s.RunSkillScript(ctx, owner, script)
	if err != nil || string(result) != `{"saved":true}` {
		t.Fatal(string(result), err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.RunSkillScript(ctx, owner, script); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestSandboxRejectsUnsafeResponsesAndRedirects(t *testing.T) {
	var reached atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		reached.Store(true)
	}))
	defer target.Close()
	const source = "print(\"private\")"
	owner := api.Scope{TenantID: "tenant", UserID: "user"}
	script := skills.ScriptRequest{Skill: "render", Path: "scripts/render.py", BundleDigest: skillbundle.Digest([]byte("fixture")), Source: source}
	ctx := harness.WithToolSession(context.Background(), harness.Session{AgentID: api.DefaultAgentID, AgentVersion: 1, ID: "session", Kind: harness.Task, Owner: owner})
	t.Setenv("LAMP_SANDBOX_TOKEN", sandboxTestToken)
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"redirect", http.StatusTemporaryRedirect, ""},
		{"error_body", http.StatusInternalServerError, sandboxTestToken},
		{"missing_result", http.StatusOK, `{"diagnostic":"private"}`},
		{"invalid_result", http.StatusOK, `{"result":1}{}`},
		{"oversize", http.StatusOK, `{"result":"` + strings.Repeat("a", maxSandboxResponse) + `"}`},
		{"credential_in_key", http.StatusOK, `{"result":{"unit-only-controller-\u0063redential":"hello"}}`},
		{"escaped_source", http.StatusOK, `{"result":{"stdout":"print(\"private\")"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			controller := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", target.URL)
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer controller.Close()
			t.Setenv("LAMP_SANDBOX_URL", controller.URL)
			s, err := configuredSandbox()
			if err != nil {
				t.Fatal(err)
			}
			value, err := s.RunSkillScript(ctx, owner, script)
			if err == nil || len(value) != 0 || strings.Contains(err.Error(), sandboxTestToken) || strings.Contains(err.Error(), source) {
				t.Fatal("unexpected success or disclosure")
			}
		})
	}
	if reached.Load() {
		t.Fatal("followed a controller redirect")
	}
}
