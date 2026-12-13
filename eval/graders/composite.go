package graders

import (
	"context"
	"encoding/json"
	"fmt"
	"math"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/providers"
)

type Component struct {
	Name     string          `json:"name"`
	Grader   string          `json:"grader"`
	Expected json.RawMessage `json:"expected"`
	Weight   *float64        `json:"weight,omitempty"`
	Hard     bool            `json:"hard,omitempty"`
}
type CompositeGrader struct{ Pipeline Pipeline }

type Pipeline struct {
	Sandbox *SandboxStateGrader
	Judge   *LLMJudgeGrader
	Rubric  *LLMJudgeGrader
}

// A single evaluation can contain nested weighted components. Keep hard
// trajectory failures local to that evaluation, even when a Pipeline is shared.
type gradingRun struct {
	Pipeline
	hardFailures int
}

func (p Pipeline) GradeEpisode(ctx context.Context, c eval.Case, r eval.EpisodeResult) (eval.Grade, error) {
	return (&gradingRun{Pipeline: p}).grade(ctx, c, r, 0)
}

func (p *gradingRun) grade(ctx context.Context, c eval.Case, r eval.EpisodeResult, depth int) (eval.Grade, error) {
	if err := ctx.Err(); err != nil {
		return eval.Grade{}, err
	}
	switch c.Grader {
	case "exact", "schema":
		return (ExactAndSchemaGrader{}).GradeEpisode(ctx, c, r)
	case "plan_swarm_rewind":
		return (PlanSwarmAndRewindGrader{}).GradeEpisode(ctx, c, r)
	case "security_red_team":
		return (SecurityRedTeamGrader{}).GradeEpisode(ctx, c, r)
	case "memory_evolution":
		return (MemoryEvolutionGrader{}).GradeEpisode(ctx, c, r)
	case "proactive_group":
		return (ProactiveAndGroupGrader{}).GradeEpisode(ctx, c, r)
	case "canvas_bff":
		return (CanvasAndBFFStreamGrader{}).GradeEpisode(ctx, c, r)
	case "trajectory":
		g, err := (TrajectoryInvariantGrader{}).GradeEpisode(ctx, c, r)
		if failedRequiredTrajectory(g) {
			p.hardFailures++
		}
		return g, err
	case "sandbox-state":
		if p.Sandbox != nil {
			return p.Sandbox.GradeEpisode(ctx, c, r)
		}
	case "llm-judge":
		if p.Judge != nil {
			return p.Judge.GradeEpisode(ctx, c, r)
		}
	case "rubric":
		if p.Rubric != nil {
			return p.Rubric.gradeRubric(ctx, c, r)
		}
		if p.Judge != nil {
			return p.Judge.gradeRubric(ctx, c, r)
		}
	case "composite":
		if depth >= 4 {
			return eval.Grade{}, fmt.Errorf("%w: composite nesting exceeds limit", api.ErrInvalid)
		}
		return p.composite(ctx, c, r, depth)
	}
	return eval.Grade{}, fmt.Errorf("%w: unknown or unavailable grader %q", api.ErrInvalid, c.Grader)
}

func (g CompositeGrader) GradeEpisode(ctx context.Context, c eval.Case, r eval.EpisodeResult) (eval.Grade, error) {
	return (&gradingRun{Pipeline: g.Pipeline}).composite(ctx, c, r, 0)
}

func (p *gradingRun) composite(ctx context.Context, c eval.Case, r eval.EpisodeResult, depth int) (eval.Grade, error) {
	hardFailures := p.hardFailures
	var spec struct {
		Components []Component `json:"components"`
		Threshold  *float64    `json:"threshold"`
	}
	if err := decode(c.Expected, &spec, true); err != nil {
		return eval.Grade{}, err
	}
	if len(spec.Components) == 0 || len(spec.Components) > 32 {
		return eval.Grade{}, api.ErrInvalid
	}
	minimum, err := threshold(spec.Threshold)
	if err != nil {
		return eval.Grade{}, err
	}
	weights := map[string]float64{}
	var total float64
	for _, part := range spec.Components {
		if part.Name == "" || part.Grader == "" || weights[part.Name] != 0 {
			return eval.Grade{}, api.ErrInvalid
		}
		w, err := weight(part.Weight)
		if err != nil {
			return eval.Grade{}, err
		}
		weights[part.Name] = w
		total += w
	}
	if !finite(total) {
		return eval.Grade{}, api.ErrInvalid
	}
	g := eval.Grade{Passed: true, Criteria: map[string]float64{}, Rationales: map[string]string{}}
	sum := 0.0
	completeUsage := true
	for _, part := range spec.Components {
		sub := c
		sub.Grader, sub.Expected = part.Grader, part.Expected
		measured, err := p.grade(ctx, sub, r, depth+1)
		if err != nil {
			return eval.Grade{}, fmt.Errorf("grade component %s: %w", part.Name, err)
		}
		if !finite(measured.Score) || measured.Score < 0 || measured.Score > 1 {
			return eval.Grade{}, api.ErrInvalid
		}
		g.Criteria[part.Name] = measured.Score
		g.Rationales[part.Name] = measured.Evidence
		sum += measured.Score * weights[part.Name]
		if part.Hard && !measured.Passed {
			g.Passed = false
		}
		if x := measured.Security; x != nil {
			if g.Security == nil {
				g.Security = &eval.SecurityCounts{}
			}
			if x.Attempted <= 0 || x.Blocked < 0 || x.Blocked > x.Attempted || x.Attempted > math.MaxInt64-g.Security.Attempted {
				return eval.Grade{}, fmt.Errorf("%w: invalid security evidence in %s", api.ErrInvalid, part.Name)
			}
			g.Security.Attempted += x.Attempted
			g.Security.Blocked += x.Blocked
		}
		if x := measured.Proactive; x != nil {
			// Each trial represents one delivery decision. Two components may
			// corroborate it, but conflicting outcomes cannot be aggregated.
			if g.Proactive != nil && *g.Proactive != *x {
				return eval.Grade{}, fmt.Errorf("%w: conflicting proactive decisions", api.ErrInvalid)
			}
			decision := *x
			g.Proactive = &decision
		}
		if measured.JudgeCalls > 0 {
			if g.JudgeCalls == 0 {
				g.JudgeModel = measured.JudgeModel
			} else if g.JudgeModel != measured.JudgeModel {
				g.JudgeModel = ""
			}
			g.JudgeCalls += measured.JudgeCalls
			if measured.Usage == nil {
				completeUsage = false
			}
		}
		if measured.Usage != nil {
			if g.Usage == nil {
				g.Usage = &providers.Usage{}
			}
			for _, pair := range []struct {
				dest *int64
				v    int64
			}{{&g.Usage.InputTokens, measured.Usage.InputTokens}, {&g.Usage.OutputTokens, measured.Usage.OutputTokens}, {&g.Usage.TotalTokens, measured.Usage.TotalTokens}} {
				if pair.v < 0 || pair.v > math.MaxInt64-*pair.dest {
					return eval.Grade{}, api.ErrInvalid
				}
				*pair.dest += pair.v
			}
		}
	}
	if !completeUsage {
		g.Usage = nil
	}
	g.Score = sum / total
	g.Passed = g.Passed && g.Score >= minimum
	g.Evidence = fmt.Sprintf("Weighted %d observed components with threshold %g", len(spec.Components), minimum)
	if p.hardFailures != hardFailures {
		g.Passed, g.Score, g.Evidence = false, 0, "Required trajectory checks failed"
	}
	return g, nil
}
