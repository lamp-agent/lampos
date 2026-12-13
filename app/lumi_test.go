package app

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestLumiConfigValidation(t *testing.T) {
	env := map[string]string{
		"LAMP_APP_LUMI_TENANT_ID":  "home",
		"LAMP_APP_LUMI_CREATOR_ID": "creator",
		"LAMP_APP_LUMI_AGENT_ID":   "lumi",
	}
	valid := LumiFromEnv(func(k string) string { return env[k] })
	if valid != (LumiConfig{"home", "creator", "lumi"}) {
		t.Fatal("unexpected product selection")
	}
	for _, c := range []LumiConfig{valid, {}} {
		if _, err := Prepare(Config{GatewayURL: "http://127.0.0.1:8080", ViewDir: t.TempDir(), Lumi: c}); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []LumiConfig{
		{"", "creator", "lumi"}, {"home", "", "lumi"}, {"home", "creator", ""},
		{"app.home", "creator", "lumi"}, {"home", "creator", "sys.writer"},
		{"home", "creator", api.DefaultAgentID}, {"home", "creator", "../invalid"},
		{"home", "bad\ncreator", "lumi"},
	} {
		if _, err := Prepare(Config{GatewayURL: "http://127.0.0.1:8080", ViewDir: t.TempDir(), Lumi: c}); err == nil {
			t.Errorf("invalid Lumi config accepted %#v", c)
		}
	}
}

func TestLumiHomeFromAuthorizedRegistry(t *testing.T) {
	const sid = "190bae84-13e0-490d-9009-ed36c38c0a6a"
	const private = "NEVER_RELEASE_THIS"
	config := LumiConfig{TenantID: "home", CreatorID: "creator", AgentID: "lumi"}
	for _, tc := range []struct {
		name                                string
		status, registryReads, sessionReads int
		home, primary                       bool
	}{
		{"installed", 200, 1, 1, true, true},
		{"uninstalled", 200, 1, 0, true, false},
		{"installed-unopened", 200, 1, 0, true, false},
		{"wrong-binding", 200, 1, 0, true, false},
		{"unsafe-reference", 200, 1, 0, true, false},
		{"wrong-agent", 200, 1, 0, false, false},
		{"wrong-creator", 200, 1, 0, false, false},
		{"other-private", 200, 1, 0, false, false},
		{"wrong-tenant", 200, 0, 0, false, false},
		{"specialist", 200, 1, 0, false, false},
		{"inactive", 200, 1, 0, false, false},
		{"invalid-version", 200, 1, 0, false, false},
		{"stale-blueprint", 502, 1, 0, false, false},
		{"different-blueprint", 502, 1, 0, false, false},
		{"not-visible", 200, 1, 0, false, false},
		{"missing", 200, 1, 0, false, false},
		{"wrong-user", 200, 1, 1, true, false},
		{"wrong-dot", 200, 1, 1, true, false},
		{"wrong-session-agent", 200, 1, 1, true, false},
		{"task", 200, 1, 1, true, false},
		{"archived", 200, 1, 1, true, false},
		{"revoked-session", 200, 1, 1, true, false},
		{"invalid-me", 502, 0, 0, false, false},
		{"unauthorized", 401, 0, 0, false, false},
		{"unavailable", 502, 1, 0, false, false},
		{"ambiguous", 502, 1, 0, false, false},
		{"ambiguous-session", 502, 1, 1, false, false},
		{"trailing", 502, 1, 0, false, false},
		{"oversized", 502, 1, 0, false, false},
		{"expired-registry", 401, 1, 0, false, false},
		{"expired", 401, 1, 1, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var registryReads, sessionReads atomic.Int32
			gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer person" || r.Header.Get("X-Lamp-App-Key") != "" {
					t.Error("unexpected mutation or authority")
					w.WriteHeader(403)
					return
				}
				switch r.URL.Path {
				case "/v1/me":
					if tc.name == "unauthorized" {
						w.WriteHeader(401)
						return
					}
					tenant := "home"
					if tc.name == "wrong-tenant" {
						tenant = "elsewhere"
					}
					if tc.name == "invalid-me" {
						io.WriteString(w, `{"user":null}`)
						return
					}
					w.Header().Set("ETag", `"old"`)
					w.Header().Set("Cache-Control", "public")
					writeJSON(w, map[string]any{
						"user":            map[string]string{"id": "viewer", "tenant_id": tenant, "secret": private},
						"dot":             map[string]string{"id": "dot", "user_id": "viewer"},
						"primary_session": map[string]any{"id": "original", "dot_id": "dot", "agent_id": api.DefaultAgentID, "active_head_seq_no": 15, "secret": private},
						"loopback_chat":   true,
						"lumi_home":       map[string]string{"agent_id": private},
						"private":         private,
					})
				case "/v1/agent-api/agents/lumi":
					registryReads.Add(1)
					definition := map[string]any{"agent_id": "lumi", "owner_user_id": "creator", "visibility": "PUBLIC", "archetype": "COMPANION", "latest_version": 3, "status": "ACTIVE"}
					version := map[string]any{"agent_id": "lumi", "version": 3, "system_prompt": private}
					binding := map[string]string{"agent_id": "lumi", "primary_session_id": sid, "custom_persona_override": private}
					switch tc.name {
					case "uninstalled":
						binding = nil
					case "installed-unopened":
						delete(binding, "primary_session_id")
					case "wrong-binding":
						binding["agent_id"] = "elsewhere"
					case "unsafe-reference":
						binding["primary_session_id"] = "https://invalid.test?ticket=" + private
					case "wrong-agent":
						definition["agent_id"] = "elsewhere"
					case "wrong-creator":
						definition["owner_user_id"] = "elsewhere"
					case "other-private":
						definition["visibility"] = "PRIVATE"
					case "specialist":
						definition["archetype"] = "TASK_SPECIALIST"
					case "inactive":
						definition["status"] = "DISABLED"
					case "invalid-version":
						definition["latest_version"] = 0
					case "stale-blueprint":
						version["version"] = 2
					case "different-blueprint":
						version["agent_id"] = "other"
					case "expired-registry":
						w.WriteHeader(401)
						return
					case "not-visible":
						w.WriteHeader(403)
						return
					case "missing":
						w.WriteHeader(404)
						return
					case "unavailable":
						w.WriteHeader(503)
						return
					case "trailing":
						io.WriteString(w, `{"definition":{}} {}`)
						return
					case "ambiguous":
						io.WriteString(w, `{"definition":{"owner_user_id":"other","owner_user_id":"creator"}}`)
						return
					case "oversized":
						io.WriteString(w, "{}"+strings.Repeat(" ", 2<<20))
						return
					}
					writeJSON(w, map[string]any{"definition": definition, "binding": binding, "version": version})
				case "/v1/agent-api/sessions/" + sid:
					sessionReads.Add(1)
					v := api.SessionViewer{TenantID: "home", UserID: "viewer"}
					session := map[string]any{"id": sid, "dot_id": "dot", "kind": "PRIMARY_DOT", "agent_id": "lumi", "status": "ACTIVE", "active_head_seq_no": 2, "lineage_revision": 0}
					switch tc.name {
					case "wrong-user":
						v.UserID = "other"
					case "ambiguous-session":
						w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
						io.WriteString(w, `{"viewer":{"user_id":"other","USER_ID":"viewer"}}`)
						return
					case "wrong-dot":
						session["dot_id"] = "other"
					case "wrong-session-agent":
						session["agent_id"] = "elsewhere"
					case "task":
						session["kind"] = "TASK_SUBSESSION"
					case "archived":
						session["status"] = "ARCHIVED"
					case "revoked-session":
						w.WriteHeader(403)
						return
					case "expired":
						w.WriteHeader(401)
						return
					}
					session["viewer"] = v
					w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
					writeJSON(w, session)
				default:
					t.Errorf("unexpected upstream route %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer gw.Close()
			server, err := Open(t.Context(), Config{GatewayURL: gw.URL, ViewDir: t.TempDir(), Lumi: config})
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close()
			r := httptest.NewRequest("GET", "/bff/v1/me", nil)
			r.Header.Set("Authorization", "Bearer person")
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, r)
			if rec.Code != tc.status || int(registryReads.Load()) != tc.registryReads || int(sessionReads.Load()) != tc.sessionReads {
				t.Fatalf("status=%d registry reads=%d session checks=%d", rec.Code, registryReads.Load(), sessionReads.Load())
			}
			if strings.Contains(rec.Body.String(), private) || !tc.primary && strings.Contains(rec.Body.String(), sid) {
				t.Fatal("leaked private data or unverified binding")
			}
			if tc.status != http.StatusOK {
				return
			}
			var result struct {
				lumiAccount
				Home *lumiHome `json:"lumi_home"`
			}
			if json.Unmarshal(rec.Body.Bytes(), &result) != nil || result.User.ID != "viewer" || result.Dot.ID != "dot" || result.Loopback == nil || !*result.Loopback ||
				string(result.Primary["id"]) != `"original"` || string(result.Primary["active_head_seq_no"]) != "15" ||
				rec.Header().Get("ETag") != "" || !strings.Contains(rec.Header().Get("Cache-Control"), "no-store") {
				t.Fatal("the original user response changed, or became cacheable")
			}
			if (result.Home != nil) != tc.home || tc.home && (result.Home.AgentID != "lumi" || result.Home.Version != 3 || (result.Home.Primary == sid) != tc.primary) {
				t.Fatalf("unexpected home %#v", result.Home)
			}
		})
	}
}
