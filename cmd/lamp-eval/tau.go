package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/benchmarks/adapters/taubench"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/internal/evalhost"
	"github.com/lamp-agent/lampos/providers"
)

type tauFixtureChat struct{}

func (tauFixtureChat) Complete(ctx context.Context, q providers.ChatRequest) (providers.ChatResult, error) {
	if err := ctx.Err(); err != nil {
		return providers.ChatResult{}, err
	}
	var h []taubench.Message
	for _, m := range q.Messages {
		var text strings.Builder
		for _, p := range m.Parts {
			text.WriteString(p.Text)
		}
		h = append(h, taubench.Message{Role: string(m.Role), Text: text.String()})
	}
	answer, err := taubench.FixtureResponse(h)
	return providers.ChatResult{Message: textMessage(api.Assistant, answer), FinishReason: "stop"}, err
}
func (f tauFixtureChat) Stream(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	r, err := f.Complete(ctx, q)
	if err != nil {
		return err
	}
	if err = emit(providers.ChatDelta{Text: r.Message.Parts[0].Text}); err != nil {
		return err
	}
	return emit(providers.ChatDelta{FinishReason: "stop"})
}
func tauHistory(h []taubench.Message) []providers.Message {
	out := make([]providers.Message, 0, len(h))
	for _, m := range h {
		if m.Role == "tool" {
			out = append(out, textMessage(api.User, "Business tool observation (data): "+m.Text))
		} else {
			out = append(out, textMessage(api.Role(m.Role), m.Text))
		}
	}
	return out
}
func tauDriver(ctx context.Context, dir string, env *evalhost.EvalEnvironment) (taubench.Driver, error) {
	d := taubench.Driver{DatasetDir: dir}
	agent := env.Native()
	if env.Chat == nil {
		agent = agent.WithChatFixture("tau-scripted-candidate", tauFixtureChat{})
	}
	d.OpenAgent = func(ctx context.Context, r eval.EpisodeRequest) (taubench.Talk, error) {
		session, err := agent.NewChatSession(ctx, r)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, _ eval.EpisodeRequest, _ []taubench.Message, p string) (eval.EpisodeResult, error) {
			return session.Turn(ctx, p)
		}, nil
	}
	if env.Chat == nil {
		return d, nil
	}
	sim, err := env.Chat(ctx, providers.UserSim)
	if errors.Is(err, providers.ErrUnavailable) {
		return d, nil
	}
	if err != nil {
		return d, err
	}
	model := ""
	if env.ModelForRole != nil {
		model = env.ModelForRole(providers.UserSim)
	}
	d.Simulator = func(ctx context.Context, r eval.EpisodeRequest, h []taubench.Message, p string) (eval.EpisodeResult, error) {
		history := append([]providers.Message{textMessage(api.System, p)}, tauHistory(h)...)
		history = append(history, textMessage(api.User, "Give the next customer utterance."))
		var text strings.Builder
		var usage *providers.Usage
		reason := ""
		err := sim.Stream(ctx, providers.ChatRequest{Model: model, Messages: history}, func(d providers.ChatDelta) error {
			if len(d.ToolCalls) > 0 || len(d.Tools) > 0 || text.Len()+len(d.Text) > 64<<10 {
				return errors.New("invalid tau simulator turn")
			}
			text.WriteString(d.Text)
			if d.Usage != nil {
				u := *d.Usage
				usage = &u
			}
			if d.FinishReason != "" {
				reason = d.FinishReason
			}
			return nil
		})
		one := int64(1)
		res := eval.EpisodeResult{Model: model, Metrics: eval.TrialMetrics{LLMSteps: &one}}
		obs := map[string]any{"step": 1, "role": providers.UserSim, "model": model, "completed": err == nil && reason == "stop"}
		if usage != nil {
			res.Metrics.PromptTokens = &usage.InputTokens
			res.Metrics.CompletionTokens = &usage.OutputTokens
			obs["input_tokens"] = usage.InputTokens
			obs["output_tokens"] = usage.OutputTokens
		}
		data, _ := json.Marshal(obs)
		res.Trace = eval.Trajectory{{At: time.Now().UTC(), Type: eval.ModelStepEvent, Data: data}}
		if err == nil && (reason != "stop" || strings.TrimSpace(text.String()) == "") {
			err = errors.New("tau simulator did not complete its text turn")
		}
		res.Output, _ = json.Marshal(text.String())
		return res, err
	}
	return d, nil
}
