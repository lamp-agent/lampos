package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/gateway/agenteval"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/providers"
)

type fixtureProbeModel struct{ providers.Loopback }

func (fixtureProbeModel) Stream(_ context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	if len(q.Tools) != 2 || !slices.ContainsFunc(q.Tools, func(d providers.ToolDefinition) bool { return d.Name == "other_catalog_choice" }) {
		return fmt.Errorf("tool catalog must contain distractors, got %v", q.Tools)
	}
	raw, _ := json.Marshal(q)
	for _, secret := range []string{"unpublished.test", "PRIVATE_REF", "private-correction", "private-grader"} {
		if strings.Contains(string(raw), secret) {
			return errors.New("fixture leaked metadata")
		}
	}
	n := 0
	for _, msg := range q.Messages {
		if msg.Role == api.Tool {
			n++
		}
	}
	if n == 0 && strings.Contains(string(raw), "from_fixture") {
		return errors.New("model saw unearned result")
	}
	delta := providers.ChatDelta{Usage: &providers.Usage{InputTokens: 7, OutputTokens: 3}, FinishReason: "stop"}
	if q.Messages[len(q.Messages)-1].Role == api.Tool {
		if !strings.Contains(string(raw), fmt.Sprintf("from_fixture_%d", n)) {
			return errors.New("incorrect turn receipt")
		}
		delta.Text = "verified"
	} else {
		delta.FinishReason = "tool_calls"
		delta.ToolCalls = []providers.ToolCall{{Name: "order_lookup", ID: "request", Arguments: `{"n":1.0}`}}
	}
	return emit(delta)
}

func TestNativeToolFixtureIsolation(t *testing.T) {
	ctx := t.Context()
	tool := api.RemoteToolSpec{Type: api.RemoteHTTP, Name: "order_lookup", Description: "Look up by number", SigningSecret: "PRIVATE_REF",
		EndpointURL: "https://unpublished.test/items", SideEffectClass: api.ReadOnly, ParametersSchema: json.RawMessage(`{"type":"object","properties":{"n":{"type":"number"}},"required":["n"]}`)}
	other := tool
	other.Name = "other_catalog_choice"
	id := "fixture-sandbox"
	snap := registry.Snapshot{Definition: registry.Definition{ID: id, OwnerUserID: "creator", LatestVersion: 1, Visibility: registry.Private, Status: registry.Active, Archetype: registry.Companion},
		Version: registry.Version{AgentID: id, Version: 1, SystemPrompt: "Look up an order.", RemoteTools: []api.RemoteToolSpec{tool, other}, ToolPolicy: registry.ToolPolicy{AllowedTools: []string{"search_memory"}}}}
	c := wire.AgentSuiteCase{ID: "order", Prompt: "Find order 1", Followups: []string{"Check again."}, Answer: "verified", MaxSteps: 4, Correction: "private-correction",
		ToolCalls: []wire.AgentToolFixture{{Turn: 1, Name: tool.Name, Arguments: `{"n":1}`, Result: `{"id":"from_fixture_1"}`},
			{Turn: 2, Name: tool.Name, Arguments: `{"n":1}`, Result: `{"id":"from_fixture_2"}`}}}
	suite, err := (wire.AgentSuiteInput{OperationID: "eval", Cases: []wire.AgentSuiteCase{c}}).Normalized()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := suite.TargetedCases()
	if err != nil {
		t.Fatal(err)
	}
	var selected eval.Case
	if err := json.Unmarshal(raw[0], &selected); err != nil {
		t.Fatal(err)
	}
	request := eval.EpisodeRequest{AgentTarget: eval.AgentTarget{AgentID: id, AgentVersion: 1}, Input: selected.Input, CaseID: c.ID, Category: selected.Category}
	d, err := NewTrialDriver(agenteval.WithAgent(TrialOptions{}, &snap, nil, func(context.Context) error { return nil }, nil))
	if err != nil {
		t.Fatal(err)
	}
	d = d.WithChatFixture("", fixtureProbeModel{})
	if _, err := d.RunEpisode(ctx, request); !errors.Is(err, api.ErrForbidden) {
		t.Fatalf("unscoped fixture: %v", err)
	}
	d.Options = agenteval.ArenaOptions(d.Options)
	d.Options.Profiles.Primary.Tools = []string{"other_catalog_choice"}
	if _, err := d.RunEpisode(ctx, request); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatalf("denied catalog: %v", err)
	}
	d.Options.Profiles.Primary.Tools = nil
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, err := d.RunEpisode(ctx, request)
			if err != nil {
				t.Errorf("fixture replay: %v, trace: %v", err, out.Trace)
				return
			}
			grade, err := (graders.Pipeline{}).GradeEpisode(ctx, selected, out)
			if err != nil || !grade.Passed || grade.Criteria["fixture_calls"] != 1 {
				t.Errorf("fixture grading %v: %v", grade, err)
			}
			data, _ := json.Marshal(out.Trace)
			if strings.Contains(string(data), "from_fixture_") {
				t.Error("fixture result in trace")
			}
		}()
	}
	wg.Wait()
	if len(snap.Version.RemoteTools) != 2 || snap.Version.ToolPolicy.AllowedTools[0] != "search_memory" {
		t.Fatal("source revision was changed")
	}
}
