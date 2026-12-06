package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
)

// The model fixture identifies the blueprint from the actual system messages
// sent over the provider's transport. Echoing a session's metadata here would
// miss regressions that resolve the latest version during durable execution.
func agentVersionProbe(w http.ResponseWriter, r *http.Request) {
	var q struct {
		Model    string
		Stream   bool
		Messages []struct {
			Role    string
			Content json.RawMessage
		}
	}
	if r.URL.Path != "/v1/chat/completions" || r.Method != http.MethodPost || json.NewDecoder(r.Body).Decode(&q) != nil || q.Model != "agent-fixture" {
		http.Error(w, "unexpected model request", http.StatusBadRequest)
		return
	}
	var versions []string
	for _, message := range q.Messages {
		if message.Role != "system" {
			continue
		}
		for _, version := range []string{"v1", "v2"} {
			if bytes.Contains(message.Content, []byte("blueprint-fixture-"+version)) {
				versions = append(versions, version)
			}
		}
	}
	answer := "observed-" + strings.Join(versions, "+")
	if q.Stream {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":%q},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n", answer)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, "{\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":%q},\"finish_reason\":\"stop\"}]}", answer)
}

type splitAgentClient struct {
	t           *testing.T
	base, token string
}

func (c splitAgentClient) request(method, path, key string, input, output any, statuses ...int) {
	c.t.Helper()
	var body []byte
	var err error
	if input != nil {
		body, err = json.Marshal(input)
		if err != nil {
			c.t.Fatal(err)
		}
	}
	req, err := http.NewRequestWithContext(c.t.Context(), method, c.base+path, bytes.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		c.t.Fatal(err)
	}
	if !slices.Contains(statuses, response.StatusCode) {
		c.t.Fatalf("%s %s: status %d, want %v: %s", method, path, response.StatusCode, statuses, data)
	}
	if output != nil {
		if err := json.Unmarshal(data, output); err != nil {
			c.t.Fatalf("%s %s: %v", method, path, err)
		}
	}
}

type agentRunReceipt struct {
	Run     string `json:"run_id"`
	Session string `json:"session_id"`
	Stream  string `json:"stream_url"`
}

func (c splitAgentClient) submit(path, key, text, session string) agentRunReceipt {
	c.t.Helper()
	body := map[string]string{"text": text}
	if session != "" {
		body["session_id"] = session
	}
	var receipt agentRunReceipt
	c.request("POST", path, key, body, &receipt, 202)
	if receipt.Run == "" || receipt.Session == "" || receipt.Stream != "/v1/sessions/"+receipt.Session+"/stream" || session != "" && receipt.Session != session {
		c.t.Fatalf("invalid receipt: %#v", receipt)
	}
	return receipt
}

func (c splitAgentClient) verifyTurns(run agentRunReceipt, expected ...string) {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var result store.Run
		c.request("GET", "/v1/runs/"+run.Run, "", nil, &result, 200)
		if result.Status == store.RunCompleted && result.CheckpointStep > 0 {
			break
		}
		switch result.Status {
		case store.RunFailed, store.RunCanceled, store.RunQuarantined, store.RunWaitingApproval:
			c.t.Fatalf("run %s ended in %s: %s", run.Run, result.Status, result.LastError)
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("timeout waiting for run %s in %s: %s", run.Run, result.Status, result.LastError)
		}
		time.Sleep(25 * time.Millisecond)
	}
	var history []eventInfo
	c.request("GET", "/v1/sessions/"+run.Session+"/events", "", nil, &history, 200)
	var replies []string
	for _, ev := range history {
		if ev.Role == api.Assistant && ev.Text != "" {
			replies = append(replies, ev.Text)
		}
	}
	if !slices.Equal(replies, expected) {
		c.t.Fatalf("session %s assistant turns %q, want %q", run.Session, replies, expected)
	}
}

func TestSplitAgentPlatformPostgresHTTP(t *testing.T) {
	model := httptest.NewServer(http.HandlerFunc(agentVersionProbe))
	t.Cleanup(model.Close)
	base, ownerToken, foreignToken := newSplitAgentFixture(t, model.URL)
	owner := splitAgentClient{t, base, ownerToken}
	foreign := splitAgentClient{t, base, foreignToken}
	const specialist = "http-private-specialist"
	const companion = "http-private-companion"
	const agentPath = "/v1/agents/" + specialist
	const messages = agentPath + "/messages"
	blueprint := func(marker string) map[string]any {
		return map[string]any{"system_prompt": marker, "model_role_overrides": map[string]string{"chat": "subagent.worker"}}
	}
	create := func(id, kind string, version map[string]any) {
		t.Helper()
		var result registry.Snapshot
		owner.request("POST", "/v1/agents", "", map[string]any{"agent_id": id, "visibility": "PRIVATE", "archetype": kind, "version": version}, &result, 201)
		if result.Definition.ID != id || result.Definition.Archetype != kind || result.Definition.Visibility != registry.Private || result.Version.Version != 1 {
			t.Fatalf("unexpected agent creation: %+v", result.Definition)
		}
		if result.Version.IFCPolicy != api.IFCStrictHITL || len(result.Version.AllowedEgressDomains) != 0 {
			t.Fatal("agent creation did not default to strict approval")
		}
	}
	open := func(path string) sessionInfo {
		t.Helper()
		var session sessionInfo
		owner.request("POST", path+"/sessions", "", map[string]string{"title": "HTTP integration"}, &session, 201)
		if session.ID == "" || session.DotID == "" {
			t.Fatalf("invalid session: %+v", session)
		}
		return session
	}

	var bootstrap struct {
		Primary sessionInfo `json:"primary_session"`
	}
	owner.request("POST", "/v1/me/bootstrap", "", nil, &bootstrap, 200)
	primary := open("/v1/agents/dot-default")
	if primary.ID != bootstrap.Primary.ID || primary.AgentID != api.DefaultAgentID || primary.Kind != harness.Primary {
		t.Fatalf("legacy and agent bootstrap disagree: %+v %+v", primary, bootstrap.Primary)
	}
	legacy := owner.submit("/v1/dot/messages", "alias-key", "alias hello", "")
	alias := owner.submit("/v1/agents/dot-default/messages", "alias-key", "alias hello", "")
	if alias != legacy || alias.Session != primary.ID {
		t.Fatalf("old and new message aliases: %+v %+v", legacy, alias)
	}
	owner.verifyTurns(alias, "alias hello")

	create(companion, registry.Companion, map[string]any{"system_prompt": "companion"})
	cp := open("/v1/agents/" + companion)
	if again := open("/v1/agents/" + companion); cp != again || cp.AgentID != companion || cp.Kind != harness.Primary || cp.ID == primary.ID || cp.DotID != primary.DotID {
		t.Fatalf("companion primary mismatch: %+v %+v", cp, again)
	}

	create(specialist, registry.TaskSpecialist, blueprint("blueprint-fixture-v1"))
	var binding registry.Binding
	owner.request("POST", "/v1/me/agents/"+specialist+"/install", "", map[string]any{}, &binding, 200)
	if binding.AgentID != specialist {
		t.Fatalf("unexpected install result: %+v", binding)
	}

	foreign.request("GET", agentPath, "", nil, nil, 404)
	foreign.request("POST", agentPath+"/versions", "", blueprint("denied"), nil, 403, 404)
	foreign.request("POST", "/v1/me/agents/"+specialist+"/install", "", map[string]any{}, nil, 403, 404)
	foreign.request("POST", agentPath+"/sessions", "", nil, nil, 403, 404)
	foreign.request("POST", messages, "foreign", map[string]string{"text": "unauthorized"}, nil, 403, 404)
	var catalog []registry.Definition
	foreign.request("GET", "/v1/agents", "", nil, &catalog, 200)
	if slices.ContainsFunc(catalog, func(d registry.Definition) bool { return d.ID == specialist || d.ID == companion }) {
		t.Fatalf("private agent visible in another tenant's catalog")
	}

	first := open(agentPath)
	if first.AgentID != specialist || first.AgentVersion != 1 || first.Kind != harness.Task || first.DotID != primary.DotID {
		t.Fatalf("unexpected first session: %+v", first)
	}
	r1 := owner.submit(messages, "original", "message one", first.ID)
	owner.verifyTurns(r1, "observed-v1")
	foreign.request("GET", "/v1/runs/"+r1.Run, "", nil, nil, 404)
	foreign.request("GET", "/v1/sessions/"+first.ID+"/events", "", nil, nil, 404)
	owner.request("POST", "/v1/agents/"+companion+"/messages", "wrong-agent", map[string]string{"session_id": first.ID, "text": "wrong agent"}, nil, 403, 404)

	implied := owner.submit(messages, "auto-v1", "implied before release", "")
	owner.verifyTurns(implied, "observed-v1")
	var published registry.Version
	version := blueprint("blueprint-fixture-v2")
	version["ifc_policy"], version["block_unaligned"] = api.IFCCleanRoom, true
	version["allowed_egress_domains"] = []string{"*.example"}
	owner.request("POST", agentPath+"/versions", "", version, nil, 400)
	version["allowed_egress_domains"] = []string{"DOCS.example", "docs.example"}
	owner.request("POST", agentPath+"/versions", "", version, &published, 201)
	if published.Version != 2 || published.AgentID != specialist {
		t.Fatalf("unexpected publication: %+v", published)
	}
	owner.request("GET", agentPath+"?version=1", "", nil, nil, 400, 409)
	var current registry.Snapshot
	owner.request("GET", agentPath, "", nil, &current, 200)
	if current.Version.Version != 2 || current.Version.SystemPrompt != "blueprint-fixture-v2" {
		t.Fatalf("lookup returned stale blueprint %+v", current.Version)
	}
	for _, v := range []registry.Version{published, current.Version} {
		if v.IFCPolicy != api.IFCCleanRoom || !v.BlockUnaligned || !slices.Equal(v.AllowedEgressDomains, []string{"docs.example"}) {
			t.Fatalf("Agent API lost IFC policy in revision %d", v.Version)
		}
	}
	if retry := owner.submit(messages, "auto-v1", "implied before release", ""); retry != implied {
		t.Fatalf("retry crossed sessions or versions: %+v %+v", implied, retry)
	}
	owner.request("POST", messages, "auto-v1", map[string]string{"text": "different operation"}, nil, 409)
	owner.verifyTurns(implied, "observed-v1")
	continued := owner.submit(messages, "continued", "message two", first.ID)
	owner.verifyTurns(continued, "observed-v1", "observed-v2")

	second := open(agentPath)
	if second.ID == first.ID || second.AgentVersion != 2 || second.AgentID != specialist || second.Kind != harness.Task {
		t.Fatalf("new task session did not resolve v2: %+v", second)
	}
	r2 := owner.submit(messages, "updated", "new version", second.ID)
	owner.verifyTurns(r2, "observed-v2")
}
