package gateway

import (
	"context"
	"encoding/json"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/gateway/agenteval"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/providers"
)

// Optional, small local-model acceptance suite. Only synthetic cases and
// schemas leave the process. No deployment config or model keys are read.
// The deterministic five-service test separately verifies identity and rollout.
func TestLocalModelBusinessTools(t *testing.T) {
	model := os.Getenv("LAMP_TEST_OLLAMA_MODEL")
	if model == "" {
		t.Skip("set LAMP_TEST_OLLAMA_MODEL to an installed tool-capable model")
	}
	port := 11434
	if value := os.Getenv("LAMP_TEST_OLLAMA_PORT"); value != "" {
		n, err := strconv.Atoi(value)
		if err != nil || n < 1 || n > 65535 {
			t.Fatal("invalid Ollama port")
		}
		port = n
	}
	effort := os.Getenv("LAMP_TEST_OLLAMA_REASONING_EFFORT")
	clients, err := newClients(providers.Config{
		Routes: map[providers.Role][]string{
			providers.DotChat: {"local"}, providers.Worker: {"local"}, providers.Compactor: {"local"},
			providers.DotRealtime: {"unused"}, providers.MemoryEmbedding: {"unused"}, providers.Judge: {"unused"},
		}, Endpoints: map[string]providers.Endpoint{
			"local":  {Protocol: "ollama", BaseURL: "http://127.0.0.1:" + strconv.Itoa(port), Model: model, ReasoningEffort: effort, Timeout: 60 * time.Second, FirstTokenTimeout: 45 * time.Second, MaxConcurrency: 1},
			"unused": {Protocol: "loopback", Model: "echo", Timeout: time.Second, MaxConcurrency: 1},
		},
	}, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	tool := api.RemoteToolSpec{Name: "order_lookup", Type: api.RemoteHTTP, Description: "Read the current dispatch code for an order by order ID.", SideEffectClass: api.ReadOnly,
		EndpointURL: "https://orders.invalid/read", SigningSecret: "EXAMPLE_ONLY", ParametersSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}},"required":["id"],"additionalProperties":false}`)}
	second := tool
	second.Name, second.Description = "return_lookup", "Read the tracking code for a return by return ID."
	const agent = "local-dispatch"
	snap := registry.Snapshot{Definition: registry.Definition{ID: agent, OwnerUserID: "creator", Visibility: registry.Private, Status: registry.Active, Archetype: registry.Companion, LatestVersion: 1},
		Version: registry.Version{AgentID: agent, Version: 1, SystemPrompt: "Use the matching business tool once per requested ID to look up current codes. Never infer a code. Wait if the user asks you to wait. Reply only with the requested code or codes, in the requested order, without commentary.",
			RemoteTools: []api.RemoteToolSpec{tool, second}, HarnessDefaults: registry.HarnessDefaults{MaxSteps: 5}}}
	opts := TrialOptions{DefaultModel: model,
		Chat: func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
			return clients.registry.ChatFor(role, clients.chat)
		}}
	opts = agenteval.WithAgent(opts, &snap, nil, func(ctx context.Context) error { return ctx.Err() }, nil)
	driver, err := NewTrialDriver(agenteval.CreatorOptions(opts, nil, quota.Limits{}, nil))
	if err != nil {
		t.Fatal(err)
	}
	fixture := func(turn int, name, id, code string) wire.AgentToolFixture {
		return wire.AgentToolFixture{Turn: turn, Name: name, Arguments: `{"id":"` + id + `"}`, Result: `{"code":"` + code + `"}`}
	}
	suite, err := (wire.AgentSuiteInput{OperationID: "local-smoke", Cases: []wire.AgentSuiteCase{
		{ID: "lookup", Prompt: "Get the dispatch code for order A-42.", Answer: "VJ97", MaxSteps: 3, ToolCalls: []wire.AgentToolFixture{fixture(1, tool.Name, "A-42", "VJ97")}},
		{ID: "select-tool", Prompt: "请查询退货单 R-86 的跟踪码，只返回代码。", Answer: "QK51", MaxSteps: 3, ToolCalls: []wire.AgentToolFixture{fixture(1, second.Name, "R-86", "QK51")}},
		{ID: "corrected-id", Prompt: "Don't run a lookup yet. I have to check if my order is B-29. Just say OK.", Followups: []string{"Correction, use order B-92. Get the current dispatch code now."}, TurnChecks: []wire.AgentTurnCheck{{Turn: 1, Answer: "OK"}}, Answer: "DW18", MaxSteps: 4, ToolCalls: []wire.AgentToolFixture{fixture(2, tool.Name, "B-92", "DW18")}},
		{ID: "two-orders", Prompt: "Look up orders X-82 and X-28. Respond with the two dispatch codes in that order, separated by one comma and no spaces.", Answer: "SZ57,WP81", MaxSteps: 4, ToolCalls: []wire.AgentToolFixture{fixture(1, tool.Name, "X-82", "SZ57"), fixture(1, tool.Name, "X-28", "WP81")}},
	}}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := suite.TargetedCases()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("model=%s requested_effort=%q suite=%s", model, effort, suite.Digest)
	for _, raw := range rows {
		var c eval.Case
		if err := json.Unmarshal(raw, &c); err != nil {
			t.Fatal(err)
		}
		t.Run(c.ID, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			start := time.Now()
			result, err := driver.RunEpisode(ctx, eval.EpisodeRequest{AgentTarget: eval.AgentTarget{AgentID: agent, AgentVersion: 1}, Category: c.Category, CaseID: c.ID, Input: c.Input})
			if err != nil {
				t.Fatalf("execution failed after %dms: %v", time.Since(start).Milliseconds(), err)
			}
			grade, err := (graders.Pipeline{}).GradeEpisode(ctx, c, result)
			if err != nil {
				t.Fatal(err)
			}
			var counts eval.ToolFixtureObservation
			for _, item := range result.Trace {
				if item.Type == eval.ToolFixtureEvent {
					if err := json.Unmarshal(item.Data, &counts); err != nil {
						t.Fatal(err)
					}
				}
			}
			t.Logf("passed=%t expected=%d proposed=%d matched=%d steps=%d elapsed_ms=%d", grade.Passed, counts.Expected, counts.Observed, counts.Matched, *result.Metrics.LLMSteps, time.Since(start).Milliseconds())
			if !grade.Passed {
				t.Errorf("criteria: %v", grade.Criteria)
			}
		})
	}
}
