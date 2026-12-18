package evalhost

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/providers"
)

type specialistModelFixture struct {
	providers.Loopback
	requests int
}

func (m *specialistModelFixture) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	m.requests++
	var asks bool
	for _, msg := range r.Messages {
		for _, p := range msg.Parts {
			if msg.Role == api.User && strings.Contains(p.Text, "synthesis detail") {
				asks = true
			}
		}
	}
	if !asks {
		return api.ErrInvalid
	}
	raw, _ := json.Marshal(map[string]any{"status": "DONE", "confidence": 1, "executive_summary": "Complete", "citations": []string{}, "detail": `{"answer":"measured"}`})
	return emit(providers.ChatDelta{Text: string(raw), FinishReason: "stop", Usage: &providers.Usage{InputTokens: 80, OutputTokens: 24, TotalTokens: 104}})
}
func TestSpecialistEvalMeasuresAuthorizedNativeTurn(t *testing.T) {
	t.Setenv("LAMP_EVAL_AGENT_DSN", "")
	env, err := OpenEvalEnvironment(t.Context(), "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	m := new(specialistModelFixture)
	env.Trial.Options.Chat = func(context.Context, providers.Role) (providers.ChatProvider, error) { return m, nil }
	target, err := env.SelectAgent(t.Context(), "sys.deep-researcher", 0)
	if err != nil {
		t.Fatal(err)
	}
	res, err := env.Native().RunChatEpisode(t.Context(), eval.EpisodeRequest{AgentTarget: target, CaseID: "actual", Trial: 1, Mode: "agent-api"}, nil, "Return a JSON object.")
	if err != nil {
		t.Fatal(err)
	}
	if m.requests != 1 || res.AgentTarget != target || res.PresentationText != `{"answer":"measured"}` || res.Metrics.PromptTokens == nil || *res.Metrics.PromptTokens != 80 {
		t.Fatalf("unexpected result model calls %d, answer %q, metrics %+v", m.requests, res.PresentationText, res.Metrics)
	}
}
