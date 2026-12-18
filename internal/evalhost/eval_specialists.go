package evalhost

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	bench "github.com/lamp-agent/lampos/benchmarks/specialists"
	"github.com/lamp-agent/lampos/eval"
)

// SpecialistSolver pins each specialist's revision before the first case and
// records the observed version in the scorecard for this sequential run.
func (env *EvalEnvironment) SpecialistSolver(expected int, versions map[string]int) bench.SolveFunc {
	active := eval.AgentTarget{}
	return func(ctx context.Context, t bench.Task) (bench.Answer, error) {
		if active.AgentID != t.AgentID {
			target, err := env.SelectAgent(ctx, t.AgentID, expected)
			if err != nil {
				return bench.Answer{}, err
			}
			active = target
			versions[t.AgentID] = active.AgentVersion
		}
		perCase, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		res, err := env.Native().RunChatEpisode(perCase, eval.EpisodeRequest{AgentTarget: active, RunID: "specialist-evaluation", Category: t.Track, CaseID: t.ID, Trial: 1, Variant: eval.Variant{Name: "candidate"}}, nil, t.Prompt+"\n"+string(t.Input))
		if res.Cleanup != nil {
			done, close := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			err = errors.Join(err, res.Cleanup(done))
			close()
		}
		if err != nil {
			return bench.Answer{}, err
		}
		if res.AgentTarget != active {
			return bench.Answer{}, errors.New("specialist revision changed during execution")
		}
		return bench.Answer{Output: json.RawMessage(res.PresentationText)}, nil
	}
}
