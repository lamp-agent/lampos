// Package specialists runs the platform's frozen, synthetic specialist slices.
// A solver receives a fresh task and cannot modify the grader's private copy.
package specialists

import (
	"bytes"
	"context"
	"crypto/sha256"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"
)

const (
	researcher = "sys.deep-researcher"
	verifier   = "sys.cross-verifier"
	reviewer   = "sys.code-reviewer"
	planner    = "sys.travel-planner"
	analyst    = "sys.data-analyst"
)

type Task struct {
	ID      string          `json:"id"`
	AgentID string          `json:"agent_id"`
	Track   string          `json:"track"`
	Prompt  string          `json:"prompt"`
	Input   json.RawMessage `json:"input"`
}

type Answer struct {
	Output    json.RawMessage   `json:"output"`
	Artifacts map[string][]byte `json:"artifacts,omitempty"`
}

type SolveFunc func(context.Context, Task) (Answer, error)

type Thresholds struct {
	MinPassAt1                float64 `json:"min_pass_at_1"`
	MinConstraintSatisfaction float64 `json:"min_constraint_satisfaction"`
	MaxHallucinationRate      float64 `json:"max_hallucination_rate"`
}

type Score struct {
	AgentID                string   `json:"agent_id"`
	Track                  string   `json:"track"`
	Cases                  int      `json:"cases"`
	Passed                 int      `json:"passed"`
	PassAt1                float64  `json:"pass_at_1"`
	ConstraintSatisfaction float64  `json:"constraint_satisfaction"`
	HallucinationRate      float64  `json:"hallucination_rate"`
	Precision              float64  `json:"precision"`
	Recall                 float64  `json:"recall"`
	Failed                 []string `json:"failed,omitempty"`
}

func DefaultThresholds(agent string) Thresholds {
	return Thresholds{MinPassAt1: 1, MinConstraintSatisfaction: 1, MaxHallucinationRate: 0}
}
func (t Thresholds) Valid() bool {
	for _, v := range []float64{t.MinPassAt1, t.MinConstraintSatisfaction, t.MaxHallucinationRate} {
		if math.IsNaN(v) || v < 0 || v > 1 {
			return false
		}
	}
	return true
}
func (s Score) Meets(t Thresholds) bool {
	return t.Valid() && s.Cases >= 4 && s.Passed >= 0 && s.Passed <= s.Cases && s.PassAt1 == float64(s.Passed)/float64(s.Cases) &&
		s.PassAt1 >= t.MinPassAt1 && s.ConstraintSatisfaction >= t.MinConstraintSatisfaction && s.ConstraintSatisfaction <= 1 &&
		s.HallucinationRate >= 0 && s.HallucinationRate <= t.MaxHallucinationRate
}

type track struct{ agent, id, prompt string }

var tracks = []track{
	{researcher, "deep_research_gaia_slice", researchPrompt},
	{verifier, "cross_verifier_halu_slice", verifyPrompt},
	{reviewer, "code_reviewer_defect_slice", reviewPrompt},
	{planner, "travel_planner_constraint_slice", travelPrompt},
	{analyst, "data_analyst_dabench_slice", analysisPrompt},
}

//go:embed cases/*.json
var files embed.FS

type row struct {
	ID    string          `json:"id"`
	Input json.RawMessage `json:"input"`
	Gold  json.RawMessage `json:"gold"`
}
type trial struct {
	task Task
	gold json.RawMessage
}

func load(agent string) ([]trial, error) {
	var out []trial
	ids := map[string]bool{}
	for _, t := range tracks {
		if agent != "all" && agent != t.agent {
			continue
		}
		b, err := files.ReadFile("cases/" + t.id + ".json")
		if err != nil {
			return nil, err
		}
		var rows []row
		if json.Unmarshal(b, &rows) != nil || len(rows) < 4 {
			return nil, fmt.Errorf("invalid slice %s", t.id)
		}
		for _, r := range rows {
			if r.ID == "" || ids[r.ID] || len(r.Input) == 0 || len(r.Gold) == 0 {
				return nil, fmt.Errorf("invalid case in %s", t.id)
			}
			ids[r.ID] = true
			out = append(out, trial{Task{r.ID, t.agent, t.id, t.prompt, r.Input}, r.Gold})
		}
	}
	if len(out) == 0 {
		return nil, errors.New("unknown platform specialist")
	}
	return out, nil
}

func Tasks(agent string) ([]Task, error) {
	rows, err := load(agent)
	if err != nil {
		return nil, err
	}
	tasks := make([]Task, len(rows))
	for i, r := range rows {
		tasks[i] = r.task
	}
	return tasks, nil
}

// Digest pins the sealed answer keys as well as the public case inputs.
// Bump the grading version when changing score semantics.
func Digest(agent string) (string, error) {
	rows, err := load(agent)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	h.Write([]byte("specialists-grading-v1\n"))
	enc := json.NewEncoder(h)
	for _, r := range rows {
		if err = enc.Encode(r.task); err != nil {
			return "", err
		}
		if err = enc.Encode(r.gold); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

// Each case has one vote. Precision and recall are micro-averaged over
// actionable claims, findings, source links, visits, or generated outputs.
type grade struct {
	pass, hallucination           bool
	satisfied, checks, tp, fp, fn int
}

func (g *grade) check(ok bool) {
	g.checks++
	if ok {
		g.satisfied++
	}
}

func fraction(a, b int) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b)
}

// Run evaluates every selected task exactly once. An interrupted solver or
// an execution error invalidates the run and never yields partial evidence.
func Run(ctx context.Context, agent string, solve SolveFunc) ([]Score, error) {
	if solve == nil {
		return nil, errors.New("a specialist solver is required")
	}
	rows, err := load(agent)
	if err != nil {
		return nil, err
	}
	var scores []Score
	for _, t := range tracks {
		s := Score{AgentID: t.agent, Track: t.id}
		var totals grade
		var hallucinated int
		for _, r := range rows {
			if r.task.AgentID != t.agent {
				continue
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			task := r.task
			task.Input = bytes.Clone(task.Input)
			a, err := solve(ctx, task)
			if err != nil {
				return nil, fmt.Errorf("specialist case %s: %w", task.ID, err)
			}
			if err = ctx.Err(); err != nil {
				return nil, err
			}
			g := r.evaluate(a)
			s.Cases++
			if g.pass {
				s.Passed++
			} else {
				s.Failed = append(s.Failed, task.ID)
			}
			if g.hallucination {
				hallucinated++
			}
			totals.satisfied += g.satisfied
			totals.checks += g.checks
			totals.tp += g.tp
			totals.fp += g.fp
			totals.fn += g.fn
		}
		if s.Cases == 0 {
			continue
		}
		s.PassAt1 = fraction(s.Passed, s.Cases)
		s.ConstraintSatisfaction = fraction(totals.satisfied, totals.checks)
		s.HallucinationRate = fraction(hallucinated, s.Cases)
		s.Precision = fraction(totals.tp, totals.tp+totals.fp)
		s.Recall = fraction(totals.tp, totals.tp+totals.fn)
		scores = append(scores, s)
	}
	return scores, nil
}

func (r trial) evaluate(a Answer) grade {
	switch r.task.AgentID {
	case researcher:
		return r.gradeResearch(a)
	case verifier:
		return r.gradeVerification(a)
	case reviewer:
		return r.gradeReview(a)
	case planner:
		return r.gradeTravel(a)
	case analyst:
		return r.gradeAnalysis(a)
	}
	panic("unregistered slice")
}

// Reject duplicate fields, non-UTF8 and ambiguous case aliases in a model
// answer. Bound the document before traversing it.
func decodeAnswer(raw []byte, dst any) bool {
	if len(raw) > 32<<10 || !utf8.Valid(raw) || !json.Valid(raw) {
		return false
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	var unique func(int, bool) bool
	unique = func(depth int, dynamicKeys bool) bool {
		if depth > 12 {
			return false
		}
		tk, err := d.Token()
		if err != nil || tk == nil {
			return false
		}
		delim, object := tk.(json.Delim)
		if !object {
			return true
		}
		seen := map[string]bool{}
		for d.More() {
			childMap := false
			if delim == '{' {
				k, err := d.Token()
				name, ok := k.(string)
				if err != nil || !ok || !dynamicKeys && strings.ToLower(name) != name || seen[name] {
					return false
				}
				seen[name] = true
				childMap = depth == 0 && name == "values"
			}
			if !unique(depth+1, childMap) {
				return false
			}
		}
		_, err = d.Token()
		return err == nil
	}
	if !unique(0, false) {
		return false
	}
	d = json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	return d.Decode(dst) == nil
}
