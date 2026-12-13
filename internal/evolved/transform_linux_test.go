package evolved

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/mutator"
	"github.com/lamp-agent/lampos/providers"
)

func TestIsolatedReviewOfPinnedTransforms(t *testing.T) {
	requireSkillVerifier(t)
	ctx := t.Context()
	for _, transform := range []string{"unique_strings", "trim_lines"} {
		t.Run(transform, func(t *testing.T) {
			cas := skillbundle.NewMemory()
			proposal := fmt.Sprintf(`{"diagnosis":"Input normalization is needed.","proposals":[{"skill":{"name":"normalize","description":"Normalize records","guidance":"Use the approved local transform.","transform":%q}}]}`, transform)
			service := mutator.Service{Bundles: cas, Resolve: func(context.Context, providers.Role) (providers.ChatProvider, error) {
				return skillArchitect{reply: proposal}, nil
			}}
			q := wire.SynthesisRequest{AgentID: "skill-demo", BaselineVersion: 1, Baseline: json.RawMessage(`{"agent_id":"skill-demo","version":1,"sandbox_policy":"` + api.AgentSandboxEphemeral + `","tool_policy":{"allowed_tools":["load_skills","run_skill_script"]}}`),
				Reserved: 1, Policy: wire.Policy{Enabled: true, Mode: wire.AutoCanary, AllowedTargets: []string{wire.SkillCrystallization}}, Inputs: []json.RawMessage{json.RawMessage(`{"prompt":"Normalize records"}`)}}
			s, err := service.Synthesize(ctx, q)
			if err != nil || len(s.Proposals) != 1 || s.Proposals[0].Rejection != "" {
				t.Fatalf("synthesis: %v %+v", err, s)
			}
			p := s.Proposals[0]
			c := wire.Candidate{Version: 2, MutationDiff: p.MutationDiff, SkillDigests: p.SkillDigests, Score: &wire.Scorecard{Verdict: wire.Passed}}
			verify := transformVerifier(cas)
			if err := arena.CheckExecution(ctx, c, nil, true, verify, c.Score); err != nil || !arena.ReadyForRollout(c) {
				t.Fatalf("missing proof %v %+v", err, c.Score)
			}
			target := arena.ExecutionTarget{Name: "other", Digest: p.SkillDigests[0], Transform: transform}
			if err := verify(ctx, target); err == nil {
				t.Fatal("accepted a different skill")
			}
			target.Name = "normalize"
			target.Transform = map[string]string{"unique_strings": "trim_lines", "trim_lines": "unique_strings"}[transform]
			if err := verify(ctx, target); err == nil {
				t.Fatal("accepted a different transform")
			}
		})
	}
}
