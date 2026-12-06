package gateway

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/skills"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestBrowserWorkflowPublicationNeedsApprovedMount(t *testing.T) {
	ctx := t.Context()
	const site = "https://reports.example/"
	post := browserflow.PostCondition{URLPattern: site}
	m := browserflow.Manifest{Name: "read-report", SkillKind: browserflow.Kind, TargetDomains: []string{"reports.example"}, FallbackOnDrift: true,
		InputSchema: json.RawMessage(`{"type":"object","properties":{},"required":[],"additionalProperties":false}`)}
	for _, op := range []string{"a", "b", "c", "d"} {
		m.SourceTraceIDs = append(m.SourceTraceIDs, browserflow.TraceID("run", "session", "reporter", 1, op))
		m.Steps = append(m.Steps, browserflow.Step{Action: "navigate", URL: site + op, PostCondition: post})
	}
	files, err := browserflow.SkillFiles(m)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := skills.NewMemory(map[string]map[string]string{m.Name: files}, nil)
	if err != nil {
		t.Fatal(err)
	}
	digest, ok := catalog.BundleDigest(m.Name)
	if !ok {
		t.Fatal("missing test package")
	}
	repo := store.NewMemory()
	owner := api.Scope{TenantID: "example", UserID: "owner"}
	token := newUUID()
	s := &service{roles: Roles{Harness: true, Gateway: true}, repo: repo, agents: repo.AgentRegistry(), skillCatalog: catalog, access: &access{keys: []credentials{{owner, sha256.Sum256([]byte(token))}}}}
	mux := http.NewServeMux()
	s.mountAgentCatalog(mux, agentAPIPrefix)
	request := func(path string, v any, want int) {
		t.Helper()
		body, e := json.Marshal(v)
		if e != nil {
			t.Fatal(e)
		}
		req := httptest.NewRequest("POST", agentAPIPrefix+"/agents"+path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("status %d, want %d: %s", rec.Code, want, rec.Body.String())
		}
	}
	with := registry.Version{SystemPrompt: "Reports", SandboxPolicy: registry.PersonalComputer, MountedSkills: []api.MountedSkill{{SkillName: m.Name, BundleDigest: digest}}, ToolPolicy: registry.ToolPolicy{AllowedTools: []string{"load_skills", "run_skill_script", "computer_browser_navigate"}}}
	without := with
	without.MountedSkills = nil
	request("", createAgent{ID: "reporter", Visibility: registry.Private, Archetype: registry.Companion, Version: with}, 403)
	request("", createAgent{ID: "reporter", Visibility: registry.Private, Archetype: registry.Companion, Version: without}, 201)
	request("/reporter/versions", with, 403)
	// Stand in for an approved rollout. The creator can carry this exact
	// mount through a prompt edit, then remove it. A stale digest cannot return.
	if _, err := s.agents.Publish(ctx, owner, "reporter", with); err != nil {
		t.Fatal(err)
	}
	with.SystemPrompt = "Summarize reports"
	request("/reporter/versions", with, 201)
	request("/reporter/versions", without, 201)
	request("/reporter/versions", with, 403)
}
