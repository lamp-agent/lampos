package graders

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

type PlanSwarmAndRewindGrader struct{}
type CanvasAndBFFStreamGrader struct{}
type platformOracle struct {
	Event  string                     `json:"event"`
	Fields map[string]json.RawMessage `json:"fields"`
}

func platformEvidence(ctx context.Context, c eval.Case, r eval.EpisodeResult, allowed map[string]bool) (eval.Grade, error) {
	if err := ctx.Err(); err != nil {
		return eval.Grade{}, err
	}
	var oracle platformOracle
	if err := decode(c.Expected, &oracle, true); err != nil {
		return eval.Grade{}, err
	}
	if !allowed[oracle.Event] || len(oracle.Fields) == 0 {
		return eval.Grade{}, fmt.Errorf("%w: unsupported platform oracle", api.ErrInvalid)
	}
	var receipt json.RawMessage
	for _, ev := range r.Trace {
		if ev.Type == oracle.Event {
			if receipt != nil {
				return booleanGrade(false, "Duplicate platform receipt"), nil
			}
			receipt = ev.Data
		}
	}
	if receipt == nil {
		return booleanGrade(false, "Missing platform receipt "+oracle.Event), nil
	}
	var obj map[string]any
	if err := decode(receipt, &obj, false); err != nil {
		return eval.Grade{}, err
	}
	checks := map[string]bool{}
	for name, raw := range oracle.Fields {
		var want any
		if err := decode(raw, &want, false); err != nil {
			return eval.Grade{}, err
		}
		got, exists := obj[name]
		actual, _ := json.Marshal(got)
		expected, _ := json.Marshal(want)
		checks[name] = exists && string(actual) == string(expected)
	}
	return checksGrade(checks)
}
func (PlanSwarmAndRewindGrader) GradeEpisode(ctx context.Context, c eval.Case, r eval.EpisodeResult) (eval.Grade, error) {
	return platformEvidence(ctx, c, r, map[string]bool{"platform.plan": true, "platform.swarm": true, "platform.rewind": true})
}
func (CanvasAndBFFStreamGrader) GradeEpisode(ctx context.Context, c eval.Case, r eval.EpisodeResult) (eval.Grade, error) {
	g, err := platformEvidence(ctx, c, r, map[string]bool{"platform.canvas": true})
	if err != nil || !g.Passed {
		return g, err
	}
	viewCount := 0
	for _, event := range r.Trace {
		if event.Type == "bff.view" {
			viewCount++
			var view struct {
				Completed     bool
				TagLeaks      *int `json:"tag_leaks"`
				Hydrates      int
				MatchedCanvas bool `json:"matched_canvas"`
			}
			if err := decode(event.Data, &view, false); err != nil {
				return eval.Grade{}, err
			}
			if !view.Completed || view.TagLeaks == nil || *view.TagLeaks != 0 || view.Hydrates < 1 || !view.MatchedCanvas {
				return booleanGrade(false, "The canvas did not reach its own hydrated slot as a safe public view"), nil
			}
			g.Criteria["canvas_view_hydrated"] = 1
		}
	}
	if viewCount > 1 || (r.Mode == "bff" && viewCount != 1) {
		return booleanGrade(false, "Expected one observed BFF presentation"), nil
	}
	return g, nil
}
