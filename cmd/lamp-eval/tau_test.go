package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/benchmarks/adapters/taubench"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/runner"
	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/providers"
)

func TestTauCLIUsesRealHarnessWithBothCandidateOutcomes(t *testing.T) {
	for _, configured := range []bool{false, true} {
		env, err := gateway.OpenEvalEnvironment(t.Context(), "", "hermetic")
		if err != nil {
			t.Fatal(err)
		}
		if configured {
			// A successful model response claims completion without any business action.
			closed := lyingTauChat{}
			resolve := func(_ context.Context, r providers.Role) (providers.ChatProvider, error) {
				if r == providers.UserSim {
					return nil, providers.ErrUnavailable
				}
				return closed, nil
			}
			env.Chat = resolve
			env.Native, err = gateway.NewNativeEvalDriver(gateway.NativeEvalOptions{Chat: resolve, DefaultModel: "lying-candidate"})
			if err != nil {
				t.Fatal(err)
			}
		}
		d, err := tauDriver(t.Context(), "", env)
		if err != nil {
			t.Fatal(err)
		}
		r, err := runner.Run(t.Context(), runner.Options{Suite: "taubench", K: 2, Concurrency: 2}, taubench.Suite{}, d, taubench.StateGrader{})
		env.Close()
		if err != nil {
			t.Fatal(err)
		}
		v := r.Variants[0]
		sessions := map[string]bool{}
		for _, tr := range v.Trials {
			if tr.Error != "" || tr.Grade == nil || tr.Grade.Passed == configured {
				t.Fatalf("configured=%t trial=%+v", configured, tr)
			}
			steps := 0
			if tr.Episode.SessionID == "" || sessions[tr.Episode.SessionID] {
				t.Fatal("trial did not get isolated candidate session", tr.Episode.SessionID)
			}
			sessions[tr.Episode.SessionID] = true
			turns := 0
			for _, o := range tr.Episode.Trace {
				if o.Type == eval.ModelStepEvent {
					steps++
					var d struct{ Step int }
					if err = json.Unmarshal(o.Data, &d); err != nil || d.Step != steps {
						t.Fatal("inconsistent episode step", string(o.Data), steps)
					}
				}
				if o.Type == "tau.candidate_session" {
					var d struct{ Detail string }
					if err = json.Unmarshal(o.Data, &d); err != nil || d.Detail != tr.Episode.SessionID {
						t.Fatal("candidate changed Dot between turns", d, err)
					}
					turns++
				}
			}
			if steps < 2 || turns < 2 || tr.Episode.Metrics.LLMSteps == nil || *tr.Episode.Metrics.LLMSteps != int64(steps) {
				t.Fatal(steps, tr.Episode.Metrics)
			}
			if !configured && tr.Episode.Model != "tau-scripted-candidate" {
				t.Fatal(tr.Episode.Model)
			}
		}
	}
}

type lyingTauChat struct{}

func TestTauUserSimulatorActuallyUsesConfiguredRole(t *testing.T) {
	env, err := gateway.OpenEvalEnvironment(t.Context(), "", "hermetic")
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	env.ModelForRole = func(role providers.Role) string {
		if role == providers.UserSim {
			return "fixture-customer"
		}
		return "fixture-agent"
	}
	env.Chat = func(_ context.Context, role providers.Role) (providers.ChatProvider, error) {
		if role == providers.UserSim {
			return customerChat{}, nil
		}
		return tauFixtureChat{}, nil
	}
	env.Native, err = gateway.NewNativeEvalDriver(gateway.NativeEvalOptions{Chat: env.Chat, ModelForRole: env.ModelForRole})
	if err != nil {
		t.Fatal(err)
	}
	d, err := tauDriver(t.Context(), "", env)
	if err != nil {
		t.Fatal(err)
	}
	r, err := runner.Run(t.Context(), runner.Options{Suite: "tau", Concurrency: 2}, taubench.Suite{}, d, taubench.StateGrader{})
	if err != nil {
		t.Fatal(err)
	}
	for _, trial := range r.Variants[0].Trials {
		if trial.Status != eval.TrialPassed || trial.Episode.Model != "fixture-agent" {
			t.Fatal(trial)
		}
		n := 0
		for _, o := range trial.Episode.Trace {
			if o.Type == eval.ModelStepEvent && strings.Contains(string(o.Data), `"role":"eval.user_sim"`) {
				n++
				if !strings.Contains(string(o.Data), `"model":"fixture-customer"`) {
					t.Fatal(string(o.Data))
				}
			}
		}
		if n != 3 || trial.Episode.Metrics.LLMSteps == nil || *trial.Episode.Metrics.LLMSteps != 7 {
			t.Fatal(n, trial.Episode.Metrics)
		}
	}
}

type customerChat struct{ providers.Loopback }

func (customerChat) Stream(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if q.Model != "fixture-customer" {
		return errors.New("customer was routed to the wrong model")
	}
	text := "###STOP###"
	switch len(q.Messages) {
	case 2:
		if strings.Contains(q.Messages[0].Parts[0].Text, "#R100") {
			text = "Please cancel order #R100."
		} else {
			text = "Please cancel booking A3C007."
		}
	case 4:
		text = "Yes, ordered by mistake."
	}
	return emit(providers.ChatDelta{Text: text, FinishReason: "stop", Usage: &providers.Usage{InputTokens: 10, OutputTokens: 2}})
}

func (lyingTauChat) Complete(ctx context.Context, q providers.ChatRequest) (providers.ChatResult, error) {
	return providers.ChatResult{Message: textMessage(api.Assistant, `{"reply":"The booking has been cancelled."}`), FinishReason: "stop"}, ctx.Err()
}
func (m lyingTauChat) Stream(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	r, err := m.Complete(ctx, q)
	if err != nil {
		return err
	}
	parts := r.Message.Parts[0].Text
	if err = emit(providers.ChatDelta{Text: strings.TrimSpace(parts)}); err != nil {
		return err
	}
	return emit(providers.ChatDelta{Usage: &r.Usage, FinishReason: "stop"})
}
