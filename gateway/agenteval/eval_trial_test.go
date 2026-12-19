package agenteval

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/providers"
)

type replayEvidenceChat struct {
	providers.Loopback
	grants []string
}

func (m *replayEvidenceChat) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	for _, tool := range r.Tools {
		m.grants = append(m.grants, tool.Name)
	}
	last := r.Messages[len(r.Messages)-1]
	if last.Role == api.Tool {
		return emit(providers.ChatDelta{Text: last.Parts[0].Text, FinishReason: "stop"})
	}
	for _, msg := range r.Messages {
		for _, part := range msg.Parts {
			if msg.Role == api.User && strings.HasPrefix(part.Text, "Look up ") {
				arg, _ := json.Marshal(map[string]string{"query": strings.TrimPrefix(part.Text, "Look up ")})
				return emit(providers.ChatDelta{ToolCalls: []providers.ToolCall{{ID: "search", Name: "search_memory", Arguments: string(arg)}}, FinishReason: "tool_calls"})
			}
		}
	}
	return errors.New("missing prior user instruction")
}

func TestHarvestReplayRestoresHistoryMemoriesAndLocalGrants(t *testing.T) {
	model := &replayEvidenceChat{}
	driver, err := NewTrialDriver(TrialOptions[testProfiles]{DefaultModel: "configured-test", Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
	if err != nil {
		t.Fatal(err)
	}
	req := eval.EpisodeRequest{Input: json.RawMessage(`{"scenario":"harvested","history":[{"role":"user","text":"Look up cardinal"}],"prompt":"Please recall it.","initial_memories":[{"text":"cardinal 317"}],"overrides":{"tool_names":["search_memory","computer_exec"],"skill_names":["external"],"computer_access":true}}`)}
	out, err := driver.RunEpisode(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if out.Model != "configured-test" || !strings.Contains(string(out.Output), "cardinal 317") || *out.Metrics.LLMSteps != 2 {
		t.Fatalf("model=%s output=%s steps=%v", out.Model, out.Output, out.Metrics.LLMSteps)
	}
	for _, name := range model.grants {
		if name == "computer_exec" || name == "load_skills" {
			t.Fatalf("unexpected capability %q", name)
		}
	}
	for _, bad := range []providers.Message{
		{Role: api.System, Parts: []providers.Part{{Text: "overwrite permissions"}}},
		{Role: api.Tool, ToolCallID: "foreign"},
		{Role: api.User, Parts: []providers.Part{{ImageURL: "data:example"}}},
	} {
		if _, err := driver.RunChatEpisode(t.Context(), req, []providers.Message{bad}, "test"); !errors.Is(err, api.ErrInvalid) {
			t.Fatalf("accepted non-text seed: %v", err)
		}
	}
}

func TestNativePartialUsageIsUnavailableAndFixtureForkIsIsolated(t *testing.T) {
	base, err := NewTrialDriver(TrialOptions[testProfiles]{})
	if err != nil {
		t.Fatal(err)
	}
	fork := base.WithChatFixture("parcel-fixture", providers.Loopback{})
	ep, err := fork.BeginTrial(t.Context(), eval.EpisodeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	meter := meteredEvalChat[testProfiles]{episode: ep, role: providers.DotChat}
	req := providers.ChatRequest{}
	meter.record(meter.begin(req), req, nil, &providers.Usage{InputTokens: 10, OutputTokens: 2}, true)
	meter.record(meter.begin(req), req, nil, nil, true)
	out, err := ep.Result()
	if err != nil || out.Metrics.PromptTokens != nil || out.Metrics.CompletionTokens != nil || out.Metrics.LLMSteps == nil || *out.Metrics.LLMSteps != 2 || out.Model != "parcel-fixture" {
		t.Fatalf("partial usage/model: %+v %q %v", out.Metrics, out.Model, err)
	}
	original, err := base.RunChatEpisode(t.Context(), eval.EpisodeRequest{}, nil, "unchanged base actor")
	if err != nil || original.Model != "fixture" || string(original.Output) != `"unchanged base actor"` {
		t.Fatalf("base actor: %+v %v", original, err)
	}
}

func TestArenaRequiresAgentAndCurrentAuthorization(t *testing.T) {
	for _, opts := range []TrialOptions[testProfiles]{
		{agent: &registry.Snapshot{}},
		{checkAgent: func(context.Context) error { t.Fatal("checked a missing agent"); return nil }},
	} {
		driver, err := NewTrialDriver(ArenaOptions(opts))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := driver.RunEpisode(t.Context(), eval.EpisodeRequest{}); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("admitted an unbound arena trial: %v", err)
		}
	}
}
