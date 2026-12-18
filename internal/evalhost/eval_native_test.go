package evalhost

import (
	"testing"

	personalbench "github.com/lamp-agent/lampos/benchmarks/lamp-personal-bench"
	host "github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/gateway"
)

func TestShippedNativeBenchRunsAgainstIndependentOracles(t *testing.T) {
	driver, err := NewNativeEvalDriver(NativeEvalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	driver = driver.WithRewindFixture(host.EvaluateWorkspaceRewind)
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

func TestNativeChatSessionKeepsHistoryAndMeasuresEachTurn(t *testing.T) {
	base, err := NewNativeEvalDriver(NativeEvalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	actor := gateway.ContextEvalChat("compact_recall", "Recall")
	driver := base.WithChatFixture("context-test", actor)
	session, err := driver.NewChatSession(t.Context(), eval.EpisodeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	first, err := session.Turn(t.Context(), gateway.EvalReferencePrefix+"private marker")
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
