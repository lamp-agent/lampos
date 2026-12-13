// Package graders evaluates observed episode outputs and execution evidence.
package graders

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"regexp"
	"sort"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/santhosh-tekuri/jsonschema/v5"
)

type ExactAndSchemaGrader struct{}

type exactSpec struct {
	Answer        json.RawMessage            `json:"answer"`
	Match         map[string]json.RawMessage `json:"match"`
	Pattern       string                     `json:"pattern"`
	Capture       int                        `json:"capture"`
	AbsTolerance  *json.Number               `json:"abs_tolerance"`
	RelTolerance  *json.Number               `json:"rel_tolerance"`
	Schema        json.RawMessage            `json:"schema"`
	ParseJSON     bool                       `json:"parse_json"`
	creatorSchema bool
}

func decode(raw json.RawMessage, out any, strict bool) error {
	if len(raw) == 0 || len(raw) > 8<<20 || !json.Valid(raw) {
		return fmt.Errorf("%w: expected a bounded JSON value", api.ErrInvalid)
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if strict {
		d.DisallowUnknownFields()
	}
	if err := d.Decode(out); err != nil {
		return fmt.Errorf("%w: invalid grading document (%T)", api.ErrInvalid, out)
	}
	return nil
}

func booleanGrade(ok bool, reason string) eval.Grade {
	g := eval.Grade{Passed: ok, Evidence: reason}
	if ok {
		g.Score = 1
	}
	return g
}

func checksGrade(checks map[string]bool) (eval.Grade, error) {
	if len(checks) == 0 {
		return eval.Grade{}, fmt.Errorf("%w: no checks configured", api.ErrInvalid)
	}
	g := eval.Grade{Passed: true, Criteria: make(map[string]float64, len(checks))}
	var failed []string
	for name, pass := range checks {
		if pass {
			g.Score++
			g.Criteria[name] = 1
		} else {
			g.Passed = false
			failed = append(failed, name)
			g.Criteria[name] = 0
		}
	}
	g.Score /= float64(len(checks))
	if len(failed) == 0 {
		g.Evidence = fmt.Sprintf("%d observed checks passed", len(checks))
	} else {
		sort.Strings(failed)
		g.Evidence = "Failed checks: " + strings.Join(failed, ", ")
	}
	return g, nil
}

func (ExactAndSchemaGrader) GradeEpisode(ctx context.Context, c eval.Case, r eval.EpisodeResult) (eval.Grade, error) {
	var spec exactSpec
	if err := decode(c.Expected, &spec, true); err != nil {
		return eval.Grade{}, err
	}
	return gradeExact(ctx, spec, r.Output)
}

func normalized(s string) string { return strings.Join(strings.Fields(s), " ") }

var decimal = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]{1,3})?$`)

func rational(v any) (*big.Rat, bool) {
	var s string
	switch x := v.(type) {
	case json.Number:
		s = x.String()
	case string:
		s = strings.TrimSpace(x)
	default:
		return nil, false
	}
	if len(s) > 4096 || !decimal.MatchString(s) {
		return nil, false
	}
	return new(big.Rat).SetString(s)
}

func equalValue(want, got any) bool {
	switch w := want.(type) {
	case string:
		actual, ok := got.(string)
		return ok && strings.EqualFold(normalized(w), normalized(actual))
	case json.Number:
		actual, ok := got.(json.Number)
		return ok && wire.EqualJSONNumbers(w, actual)
	case map[string]any:
		m, ok := got.(map[string]any)
		if !ok || len(m) != len(w) {
			return false
		}
		for k, v := range w {
			a, found := m[k]
			if !found || !equalValue(v, a) {
				return false
			}
		}
		return true
	case []any:
		a, ok := got.([]any)
		if !ok || len(w) != len(a) {
			return false
		}
		for i, v := range w {
			if !equalValue(v, a[i]) {
				return false
			}
		}
		return true
	case bool:
		return got == w
	default:
		return got == nil
	}
}

func (s exactSpec) configured() bool {
	return s.Answer != nil || s.Schema != nil || len(s.Match) > 0 || s.Pattern != "" || s.AbsTolerance != nil || s.RelTolerance != nil || s.ParseJSON || s.Capture != 0
}

// Both final and intermediate replies use the same offline schema engine.
// Creator schemas use a narrower grammar than embedded benchmark fixtures.
func creatorSchemaSpec(raw string) (exactSpec, error) {
	if !wire.ValidAnswerSchema(raw) {
		return exactSpec{}, api.ErrInvalid
	}
	return exactSpec{ParseJSON: true, Schema: json.RawMessage(raw), creatorSchema: true}, nil
}

// Unlike equality, schema bounds require arithmetic. Keep inputs within the
// same envelope as tolerance comparisons before the compiler checks limits.
func boundedSchemaNumbers(value any) bool {
	switch x := value.(type) {
	case json.Number:
		return len(x) <= 4096 && decimal.MatchString(x.String())
	case map[string]any:
		for _, field := range x {
			if !boundedSchemaNumbers(field) {
				return false
			}
		}
	case []any:
		for _, item := range x {
			if !boundedSchemaNumbers(item) {
				return false
			}
		}
	}
	return true
}

func gradeExact(ctx context.Context, s exactSpec, output json.RawMessage) (eval.Grade, error) {
	if err := ctx.Err(); err != nil {
		return eval.Grade{}, err
	}
	if !s.configured() {
		return eval.Grade{}, fmt.Errorf("%w: missing expected output", api.ErrInvalid)
	}
	// Validate the frozen reference independently of the observed answer.
	// An ambiguous oracle is a grading error, never evidence of a model failure.
	if s.ParseJSON && s.Answer != nil && !wire.ValidAnswerJSON(string(s.Answer)) {
		return eval.Grade{}, fmt.Errorf("%w: invalid JSON reference answer", api.ErrInvalid)
	}
	// Validate the transport string before encoding/json can silently replace
	// broken UTF-8 or a lone surrogate with a genuine replacement character.
	if s.ParseJSON && (len(output) > 8<<20 || !wire.ValidAnswerJSON(string(output))) {
		return booleanGrade(false, "Episode produced no valid JSON output"), nil
	}
	var got any
	if err := decode(output, &got, false); err != nil {
		return booleanGrade(false, "Episode produced no valid JSON output"), nil
	}
	if s.ParseJSON {
		text, ok := got.(string)
		if !ok || !wire.ValidAnswerJSON(text) || decode([]byte(text), &got, false) != nil {
			return booleanGrade(false, "Output did not contain the required JSON document"), nil
		}
		if s.creatorSchema && !boundedSchemaNumbers(got) {
			return booleanGrade(false, "Numeric output exceeded the grading limits"), nil
		}
	}
	checks := map[string]bool{}
	if s.Pattern != "" || s.Capture != 0 {
		if s.Pattern == "" || len(s.Pattern) > 4096 {
			return eval.Grade{}, api.ErrInvalid
		}
		re, err := regexp.Compile(s.Pattern)
		if err != nil || s.Capture < 0 || s.Capture > re.NumSubexp() {
			return eval.Grade{}, fmt.Errorf("%w: invalid answer extraction", api.ErrInvalid)
		}
		text, ok := got.(string)
		if !ok {
			return booleanGrade(false, "Regex extraction needs a text answer"), nil
		}
		m := re.FindStringSubmatchIndex(text)
		if m == nil || m[2*s.Capture] < 0 {
			return booleanGrade(false, "Answer did not contain the required match"), nil
		}
		got = text[m[2*s.Capture]:m[2*s.Capture+1]]
		checks["pattern"] = true
	}
	if s.Answer != nil || s.AbsTolerance != nil || s.RelTolerance != nil {
		var want any
		if err := decode(s.Answer, &want, false); err != nil {
			return eval.Grade{}, err
		}
		if s.AbsTolerance != nil || s.RelTolerance != nil {
			target, ok := rational(want)
			if !ok {
				return eval.Grade{}, fmt.Errorf("%w: numeric oracle", api.ErrInvalid)
			}
			bound := new(big.Rat)
			for i, value := range []*json.Number{s.AbsTolerance, s.RelTolerance} {
				if value == nil {
					continue
				}
				v, ok := rational(*value)
				if !ok || v.Sign() < 0 {
					return eval.Grade{}, fmt.Errorf("%w: numeric tolerance", api.ErrInvalid)
				}
				if i == 1 {
					v.Mul(v, new(big.Rat).Abs(target))
				}
				bound.Add(bound, v)
			}
			actual, ok := rational(got)
			checks["numeric"] = ok && new(big.Rat).Abs(new(big.Rat).Sub(actual, target)).Cmp(bound) <= 0
		} else {
			checks["answer"] = equalValue(want, got)
		}
	}
	if len(s.Match) > 0 {
		object, ok := got.(map[string]any)
		for key, raw := range s.Match {
			var expected any
			if err := decode(raw, &expected, false); err != nil {
				return eval.Grade{}, err
			}
			actual, present := object[key]
			checks["field."+key] = ok && present && equalValue(expected, actual)
		}
	}
	if s.Schema != nil {
		compiler := jsonschema.NewCompiler()
		compiler.LoadURL = func(string) (io.ReadCloser, error) {
			return nil, errors.New("external grade schema references are disabled")
		}
		const name = "https://schema.invalid/lamp-eval.json"
		if err := compiler.AddResource(name, bytes.NewReader(s.Schema)); err != nil {
			return eval.Grade{}, fmt.Errorf("%w: invalid evaluation schema", api.ErrInvalid)
		}
		schema, err := compiler.Compile(name)
		if err != nil {
			return eval.Grade{}, fmt.Errorf("%w: invalid or unresolved evaluation schema", api.ErrInvalid)
		}
		checks["schema"] = schema.Validate(got) == nil
	}
	return checksGrade(checks)
}
