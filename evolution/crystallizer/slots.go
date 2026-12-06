package crystallizer

import (
	"context"
	"encoding/json"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
	"github.com/lamp-agent/lampos/eval/harvester"
)

const instruction = `You are TraceCompiler. Compare each owner input's shape and intent with the corresponding recorded control. Values have already been matched by exact digest. Select one of each entry's choices. Reply only with {"slots":[{"step":2,"name":"quarter","format":"quarter"}]} using the exact step, name and format from each choice in order. Return {"slots":[]} for an empty list. No extra fields, text, code or tool calls.`

type slot struct {
	Step   int    `json:"step"`
	Name   string `json:"name"`
	Format string `json:"format"`
}

type observation struct {
	Step        int    `json:"step"`
	Action      string `json:"action"`
	OwnerHint   string `json:"owner_hint"`
	ControlHint string `json:"control_hint"`
	Choices     []slot `json:"choices"`
}

type property struct {
	Type      string `json:"type"`
	Format    string `json:"format"`
	MaxLength int    `json:"maxLength,omitempty"`
}

type inputSchema struct {
	Type                 string              `json:"type"`
	AdditionalProperties bool                `json:"additionalProperties"`
	Properties           map[string]property `json:"properties"`
	Required             []string            `json:"required"`
}

type episode struct {
	workflow     browserflow.Manifest
	observations []observation
	properties   map[string]property
}

var (
	quarter = regexp.MustCompile(`^[0-9]{4}-Q[1-4]$`)
	date    = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}$`)
)

func hint(text string) string {
	text = strings.ToLower(text)
	switch {
	case strings.Contains(text, "quarter"), strings.Contains(text, "季度"):
		return "quarter"
	case strings.Contains(text, "date"), strings.Contains(text, "日期"):
		return "date"
	case strings.Contains(text, "filter"), strings.Contains(text, "筛选"):
		return "filter"
	case strings.Contains(text, "query"), strings.Contains(text, "search"), strings.Contains(text, "搜索"):
		return "query"
	case strings.Contains(text, "id"), strings.Contains(text, "编号"):
		return "id"
	}
	return "unknown"
}

type match struct {
	value  string
	intent string
}

// matchInputs hashes complete candidate spans locally. Keep tokens intact
// (e.g. a year inside a quarter is not an independent owner instruction).
// Han text can occur directly next to an identifier without whitespace.
func matchInputs(ctx context.Context, prompt, runID string, wanted map[string]bool) (map[string]match, error) {
	found := make(map[string]match)
	if len(wanted) == 0 {
		return found, nil
	}
	// A redaction marker must never itself be mistaken for an owner value.
	prompt = strings.ReplaceAll(harvester.RedactSecretsAndPII(prompt), "[redacted]", "\x00")
	runes := []rune(prompt)
	var offsets []int
	for pos := range prompt {
		offsets = append(offsets, pos)
	}
	offsets = append(offsets, len(prompt))
	word := func(r rune) bool {
		return (unicode.IsLetter(r) && !unicode.Is(unicode.Han, r)) || unicode.IsDigit(r) || r == '_' || r == '-'
	}
	boundary := func(i int) bool {
		return i == 0 || i == len(runes) || !word(runes[i-1]) || !word(runes[i])
	}
	// The bound applies across all slots in the episode. Never dispatch the
	// model if evidence is missing or this offline work budget is exhausted.
	budget := 65536
	for start, r := range runes {
		if !boundary(start) || unicode.IsSpace(r) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for end := start + 1; end <= min(len(runes), start+512); end++ {
			if !boundary(end) || unicode.IsSpace(runes[end-1]) {
				continue
			}
			budget--
			if budget < 0 {
				return nil, api.ErrInvalid
			}
			value := prompt[offsets[start]:offsets[end]]
			if strings.ContainsRune(value, 0) {
				break
			}
			hash := browserflow.HashValue(runID, value)
			if wanted[hash] {
				found[hash] = match{value, hint(prompt[offsets[max(0, start-24)]:offsets[start]])}
				if len(found) == len(wanted) {
					return found, nil
				}
			}
		}
	}
	return nil, api.ErrInvalid
}

// Reject an episode if another recorded control or URL echoes the typed
// literal. Copying that anchor would both pin the old value and publish it.
func echoes(steps []browserflow.Step, value string) bool {
	value = strings.ToLower(value)
	contains := func(s string) bool {
		if len(value) < 3 {
			return strings.EqualFold(s, value)
		}
		return strings.Contains(strings.ToLower(s), value)
	}
	anchor := func(s browserflow.SelectorBundle) bool {
		return contains(s.Name) || contains(s.TestID) || contains(s.QA) || contains(s.ID) ||
			contains(s.FieldName) || contains(s.Label) || contains(s.Text) || contains(s.CSS)
	}
	for _, s := range steps {
		p := s.PostCondition
		if contains(s.URL) || contains(p.URLPattern) || anchor(s.Selector) || p.Landmark != nil && anchor(*p.Landmark) {
			return true
		}
	}
	return false
}

func (e *episode) align(ctx context.Context, q Request) error {
	wanted := map[string]bool{}
	for _, t := range q.Steps {
		if t.Action == "select" || t.Action == "fill" {
			wanted[t.ValueHash] = true
		}
	}
	found, err := matchInputs(ctx, q.OwnerPrompt, q.Steps[0].RunID, wanted)
	if err != nil {
		return err
	}
	used := map[string]bool{}
	for name := range e.properties {
		used[name] = true
	}
	for i, t := range q.Steps {
		if t.Action != "select" && t.Action != "fill" {
			continue
		}
		m, ok := found[t.ValueHash]
		if !ok || m.value == "" || echoes(e.workflow.Steps, m.value) {
			return api.ErrInvalid
		}
		s := t.Selector
		o := observation{Step: len(e.workflow.Steps) - len(q.Steps) + i + 1, Action: t.Action, OwnerHint: m.intent, ControlHint: hint(s.Name + " " + s.FieldName + " " + s.Label + " " + s.TestID)}
		var formats []string
		switch {
		case quarter.MatchString(m.value):
			formats = []string{"quarter"}
		case date.MatchString(m.value):
			formats = []string{"date"}
		case o.ControlHint == "id" || o.ControlHint == "query" || o.ControlHint == "filter":
			formats = []string{o.ControlHint}
		default:
			formats = []string{"query", "filter", "id"}
		}
		for _, format := range formats {
			if browserflow.ValidateInputValue(format, m.value, 0) != nil {
				continue
			}
			name := format
			for n := 2; used[name]; n++ {
				name = format + "_" + strconv.Itoa(n)
			}
			used[name] = true
			o.Choices = append(o.Choices, slot{o.Step, name, format})
		}
		if len(o.Choices) == 0 {
			return api.ErrInvalid
		}
		e.observations = append(e.observations, o)
	}
	return nil
}

func (e *episode) materialize(slots []slot) (browserflow.Manifest, error) {
	var zero browserflow.Manifest
	if len(slots) != len(e.observations) {
		return zero, api.ErrInvalid
	}
	w := e.workflow
	for i, s := range slots {
		if !slices.Contains(e.observations[i].Choices, s) {
			return zero, api.ErrInvalid
		}
		w.Steps[s.Step-1].Parameter = s.Name
		e.properties[s.Name] = property{Type: "string", Format: s.Format}
	}
	required := []string{}
	for name := range e.properties {
		required = append(required, name)
	}
	slices.Sort(required)
	schema, err := json.Marshal(inputSchema{Type: "object", Properties: e.properties, Required: required})
	if err != nil {
		return zero, err
	}
	w.InputSchema = schema
	if err := w.Validate(); err != nil {
		return zero, err
	}
	return w, nil
}
