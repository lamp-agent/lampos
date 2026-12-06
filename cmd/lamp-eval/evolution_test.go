package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEvolutionCLIUsesAuthenticatedAgentEndpoints(t *testing.T) {
	t.Setenv("LAMP_EVAL_TOKEN", "owner-token")
	const campaign = "65079a6b-246a-48de-9fbe-8fa0ad32c2e1"
	const operation = "f723586a-03da-4823-93cd-65d49dc18ec1"
	policy := filepath.Join(t.TempDir(), "policy.json")
	if err := os.WriteFile(policy, []byte(`{"mode":"DISABLED"}`), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		action, method, path string
		flags                []string
	}{
		{"list", "GET", "campaigns", nil},
		{"trigger", "POST", "trigger", []string{"--operation-id", operation}},
		{"trigger", "POST", "trigger", nil},
		{"approve", "POST", campaign + "/approve", []string{"--campaign-id", campaign}},
		{"reject", "POST", campaign + "/reject", []string{"--campaign-id", campaign}},
		{"rollback", "POST", campaign + "/rollback", []string{"--campaign-id", campaign}},
		{"get-policy", "GET", "policy", nil},
		{"set-policy", "PUT", "policy", []string{"--file", policy}},
	} {
		t.Run(tc.action, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != tc.method || r.URL.Path != "/v1/agent-api/agents/reviewer/evolution/"+tc.path || r.Header.Get("Authorization") != "Bearer owner-token" {
					t.Errorf("wrong endpoint %s %s", r.Method, r.URL.Path)
				}
				if tc.action == "trigger" {
					op := r.Header.Get("Idempotency-Key")
					if !validID(op) || len(tc.flags) > 0 && op != operation {
						t.Errorf("wrong operation id %q", op)
					}
					w.WriteHeader(202)
				}
				if tc.method == "PUT" {
					raw, err := io.ReadAll(r.Body)
					if err != nil || string(raw) != `{"mode":"DISABLED"}` {
						t.Error("wrong submitted policy")
					}
				}
				io.WriteString(w, `{"ok":true}`)
			}))
			defer up.Close()
			args := append([]string{"evolution", tc.action, "--agent-id", "reviewer", "--gateway", up.URL}, tc.flags...)
			var out, log bytes.Buffer
			if err := command(t.Context(), args, &out, &log); err != nil || strings.TrimSpace(out.String()) != `{"ok":true}` {
				t.Fatal(err, out.String())
			}
			if strings.Contains(log.String(), "owner-token") {
				t.Fatal("credential leaked into logs")
			}
			if tc.action == "trigger" && !strings.Contains(log.String(), "Trigger operation") {
				t.Fatal("no retry receipt reported")
			}
		})
	}
	for _, args := range [][]string{{"approve", "--agent-id", "reviewer"}, {"trigger", "--agent-id", "reviewer", "--operation-id", "bogus"}, {"list", "--agent-id", "../reviewer"}} {
		if err := command(t.Context(), append([]string{"evolution"}, args...), io.Discard, io.Discard); err == nil {
			t.Fatalf("accepted invalid invocation %v", args)
		}
	}
}
