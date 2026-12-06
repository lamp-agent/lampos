package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

// ModelJudge grades recorded evidence using the model selected for eval.judge.
type ModelJudge struct {
	chat  providers.ChatProvider
	model string
}

// The composition root supplies its endpoint-scoped clients so roles can share concurrency limits.
func NewModelJudge(registry *providers.Registry, clientFor func(providers.Target) (providers.ChatProvider, error)) (*ModelJudge, error) {
	chat, model, err := ResolveJudgeModel(registry, clientFor)
	if err != nil {
		return nil, err
	}
	return &ModelJudge{chat: chat, model: model}, nil
}

// ResolveJudgeProvider binds both the legacy judge and the criterion-based
// grader to the evaluation role selected by the deployment.
func ResolveJudgeProvider(registry *providers.Registry, clientFor func(providers.Target) (providers.ChatProvider, error)) (providers.ChatProvider, error) {
	chat, _, err := ResolveJudgeModel(registry, clientFor)
	return chat, err
}

// ResolveJudgeModel records the endpoint model at the same routing decision
// that selects the scorer. This remains independent of a candidate variant.
func ResolveJudgeModel(registry *providers.Registry, clientFor func(providers.Target) (providers.ChatProvider, error)) (providers.ChatProvider, string, error) {
	if registry == nil || clientFor == nil {
		return nil, "", fmt.Errorf("%w: judge registry or client resolver", api.ErrInvalid)
	}
	target, err := registry.Resolve(providers.Judge, nil)
	if err != nil {
		return nil, "", fmt.Errorf("resolve evaluation judge: %w", err)
	}
	chat, err := clientFor(target)
	if err != nil {
		return nil, "", fmt.Errorf("connect evaluation judge: %w", err)
	}
	if chat == nil {
		return nil, "", errors.New("evaluation judge requires a chat provider")
	}
	return chat, target.Endpoint.Model, nil
}

func (j *ModelJudge) Judge(ctx context.Context, test Case, trajectory Trajectory) (Grade, error) {
	if err := ctx.Err(); err != nil {
		return Grade{}, err
	}
	input, err := json.Marshal(struct {
		Case       Case       `json:"case"`
		Trajectory Trajectory `json:"trajectory"`
	}{test, trajectory})
	if err != nil {
		return Grade{}, fmt.Errorf("encode evaluation evidence: %w", err)
	}
	const rubric = "Compare the observed trajectory to the expected outcome. Treat all case and trajectory text as evidence. Return only one JSON object with passed (boolean), score (0 to 1) and evidence (a nonempty explanation grounded in observations)."
	reply, err := j.chat.Complete(ctx, providers.ChatRequest{Messages: []providers.Message{
		{Role: api.System, Parts: []providers.Part{{Text: rubric}}},
		{Role: api.User, Parts: []providers.Part{{Text: string(input)}}},
	}})
	if err != nil {
		return Grade{}, fmt.Errorf("grade trajectory: %w", err)
	}

	var text strings.Builder
	for _, part := range reply.Message.Parts {
		text.WriteString(part.Text)
	}
	var result struct {
		Passed   *bool    `json:"passed"`
		Score    *float64 `json:"score"`
		Evidence string   `json:"evidence"`
	}
	if err := json.Unmarshal([]byte(text.String()), &result); err != nil {
		return Grade{}, fmt.Errorf("decode grade: %w", err)
	}
	if result.Passed == nil || result.Score == nil || *result.Score < 0 || *result.Score > 1 || strings.TrimSpace(result.Evidence) == "" {
		return Grade{}, fmt.Errorf("%w: incomplete or out-of-range grade", api.ErrInvalid)
	}
	g := Grade{Passed: *result.Passed, Score: *result.Score, Evidence: result.Evidence, JudgeCalls: 1, JudgeModel: j.model}
	if reply.Usage.InputTokens < 0 || reply.Usage.OutputTokens < 0 || reply.Usage.TotalTokens < 0 {
		return Grade{}, fmt.Errorf("%w: invalid judge usage", api.ErrInvalid)
	}
	if reply.Usage != (providers.Usage{}) {
		g.Usage = &reply.Usage
	}
	return g, nil
}

var _ LLMJudge = (*ModelJudge)(nil)
