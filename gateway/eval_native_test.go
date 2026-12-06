package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	personalbench "github.com/lamp-agent/lampos/benchmarks/lamp-personal-bench"
	host "github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/providers"
)

func TestShippedNativeBenchRunsAgainstIndependentOracles(t *testing.T) {
	driver, err := NewNativeEvalDriver(NativeEvalOptions{RewindFixture: host.EvaluateWorkspaceRewind})
	if err != nil {
		t.Fatal(err)
	}
	cases, err := (personalbench.Loader{}).Load(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		t.Run(c.ID, func(t *testing.T) {
			t.Parallel()
			res, err := driver.RunEpisode(t.Context(), eval.EpisodeRequest{CaseID: c.ID, Category: c.Category, Input: c.Input})
			if err != nil {
				t.Fatal(err)
			}
			g, err := (graders.Pipeline{}).GradeEpisode(t.Context(), c, res)
			if err != nil || !g.Passed {
				t.Fatalf("grade=%+v err=%v output=%s", g, err, res.Output)
			}
			if res.Model != "fixture" || res.Metrics.LLMSteps == nil || res.Metrics.CostUSD == nil || *res.Metrics.CostUSD != 0 {
				t.Fatalf("missing fixture telemetry: %+v", res.Metrics)
			}
		})
	}
}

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
	driver, err := NewNativeEvalDriver(NativeEvalOptions{DefaultModel: "configured-test", Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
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
	base, err := NewNativeEvalDriver(NativeEvalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fork := base.WithChatFixture("parcel-fixture", providers.Loopback{})
	ep, err := fork.episode(t.Context(), eval.EpisodeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	meter := meteredEvalChat{episode: ep, role: providers.DotChat}
	req := providers.ChatRequest{}
	meter.record(meter.begin(req), req, nil, &providers.Usage{InputTokens: 10, OutputTokens: 2}, true)
	meter.record(meter.begin(req), req, nil, nil, true)
	out, err := ep.result()
	if err != nil || out.Metrics.PromptTokens != nil || out.Metrics.CompletionTokens != nil || out.Metrics.LLMSteps == nil || *out.Metrics.LLMSteps != 2 || out.Model != "parcel-fixture" {
		t.Fatalf("partial usage/model: %+v %q %v", out.Metrics, out.Model, err)
	}
	original, err := base.RunChatEpisode(t.Context(), eval.EpisodeRequest{}, nil, "unchanged base actor")
	if err != nil || original.Model != "fixture" || string(original.Output) != `"unchanged base actor"` {
		t.Fatalf("base actor: %+v %v", original, err)
	}
}

func TestNativeChatSessionKeepsHistoryAndMeasuresEachTurn(t *testing.T) {
	base, err := NewNativeEvalDriver(NativeEvalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	actor := contextEvalChat{scenario: "compact_recall", question: "Recall"}
	driver := base.WithChatFixture("context-test", actor)
	session, err := driver.NewChatSession(t.Context(), eval.EpisodeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	first, err := session.Turn(t.Context(), referencePrefix+"private marker")
	if err != nil {
		t.Fatal(err)
	}
	second, err := session.Turn(t.Context(), "Recall")
	if err != nil || second.Owner != first.Owner || second.SessionID != first.SessionID || string(second.Output) != `"private marker"` {
		t.Fatalf("same-session recall %s: %v", second.Output, err)
	}
	for _, part := range []eval.EpisodeResult{first, second} {
		if part.Metrics.LLMSteps == nil || *part.Metrics.LLMSteps != 1 {
			t.Fatalf("per-turn metrics: %+v", part.Metrics)
		}
	}
	other, err := driver.NewChatSession(t.Context(), eval.EpisodeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := other.Turn(t.Context(), "Recall")
	if err != nil || foreign.Owner == first.Owner || foreign.SessionID == first.SessionID || string(foreign.Output) != `"unavailable"` {
		t.Fatalf("different-session recall %s: %v", foreign.Output, err)
	}
}
