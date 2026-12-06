package eval

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

type judgeFixture struct {
	providers.Loopback
	response string
}

func (f *judgeFixture) Complete(context.Context, providers.ChatRequest) (providers.ChatResult, error) {
	return providers.ChatResult{Message: providers.Message{
		Role: api.Assistant, Parts: []providers.Part{{Text: f.response}},
	}}, nil
}

func TestEvaluationUsesJudgeRole(t *testing.T) {
	cfg := providers.Config{
		Endpoints: map[string]providers.Endpoint{},
		Routes:    map[providers.Role][]string{},
	}
	for _, name := range []string{"agent", "independent-judge"} {
		cfg.Endpoints[name] = providers.Endpoint{Protocol: "loopback", Model: name, Timeout: time.Second, MaxConcurrency: 1}
	}
	for _, role := range []providers.Role{providers.DotChat, providers.Compactor, providers.DotRealtime, providers.Worker, providers.MemoryEmbedding} {
		cfg.Routes[role] = []string{"agent"}
	}
	cfg.Routes[providers.Judge] = []string{"independent-judge"}
	registry, err := providers.NewRegistry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	fixture := &judgeFixture{response: `{"passed":false,"score":0,"evidence":"No artifact was produced."}`}
	judge, err := NewModelJudge(registry, func(target providers.Target) (providers.ChatProvider, error) {
		if target.Name != "independent-judge" {
			t.Fatalf("selected endpoint %q", target.Name)
		}
		return fixture, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	test := Case{ID: "artifact", Expected: json.RawMessage(`{"present":true}`)}
	grade, err := judge.Judge(context.Background(), test, nil)
	if err != nil || grade.Passed || grade.Score != 0 || grade.Evidence == "" {
		t.Fatal(grade, err)
	}
	fixture.response = `{"score":0,"evidence":"missing passed"}`
	if _, err := judge.Judge(context.Background(), test, nil); !errors.Is(err, api.ErrInvalid) {
		t.Fatalf("missing field: %v", err)
	}
}
