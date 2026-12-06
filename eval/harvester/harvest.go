// Package harvester turns one explicitly selected, authorized session into a
// portable case. Its source provides the last complete conversational turn and
// only the context that was available when that turn ran.
package harvester

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/eval"
)

type Message struct {
	Role api.Role `json:"role"`
	Text string   `json:"text"`
}

type AttributedMessage struct {
	Message
	Speaker *Speaker `json:"speaker,omitempty"`
}

type Overrides struct {
	DisabledMiddleware []string `json:"disabled_middleware,omitempty"`
	Model              string   `json:"model,omitempty"`
	ModelRole          string   `json:"model_role,omitempty"`
	MaxRecentTurns     *int     `json:"max_recent_turns,omitempty"`
	MaxContextTokens   *int     `json:"max_context_tokens,omitempty"`
	MaxSteps           *int     `json:"max_steps,omitempty"`
	MaxToolConcurrency *int     `json:"max_tool_concurrency,omitempty"`
	CodeModeEnabled    *bool    `json:"code_mode_enabled,omitempty"`
	ComputerAccess     *bool    `json:"computer_access,omitempty"`
	KeepFullToolTurns  *int     `json:"keep_full_tool_turns,omitempty"`
	SyncCallContext    *bool    `json:"sync_call_context,omitempty"`
	ToolNames          []string `json:"tool_names,omitzero"`
	SkillNames         []string `json:"skill_names,omitzero"`
}

type Trace struct {
	Owner                     api.Scope
	SessionID, Prompt, Answer string
	History                   []Message
	Memories, Tools, Skills   []string
	Overrides                 Overrides
	State                     State
	// History authors followed by the target prompt's author, when attributed.
	Participants   []*api.Participant
	OtherSpeakers  []*api.Participant
	Counterfactual *Counterfactual
}

// Counterfactual holds the distinct evidence of a personal correction. The
// corrected answer stays in Trace.Answer, which is private to the grader.
type Counterfactual struct {
	FailedAttemptSummary string
	HumanCorrection      string
}

type Source interface {
	LoadEvalTrace(context.Context, api.Scope, string) (Trace, error)
}

type Options struct {
	Owner  api.Scope
	Source Source
	// AdditionalRedactions handles deployment-specific names or identifiers.
	// These patterns extend the baseline applied to every export.
	AdditionalRedactions []*regexp.Regexp
}

var (
	identifier = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$`)
	modelName  = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.:-]*(/[a-zA-Z0-9_][a-zA-Z0-9_.:-]*)*$`)
)

func HarvestSessionToCase(ctx context.Context, sessionID string, opts Options) (eval.Case, error) {
	if err := opts.Owner.Validate(); err != nil {
		return eval.Case{}, err
	}
	compartment, err := traffic.ForRequest(ctx, opts.Owner.TenantID, opts.Owner.UserID)
	if err != nil || compartment.Class != traffic.Live {
		return eval.Case{}, api.ErrForbidden
	}
	if sessionID == "" || opts.Source == nil {
		return eval.Case{}, api.ErrInvalid
	}
	trace, err := opts.Source.LoadEvalTrace(ctx, opts.Owner, sessionID)
	if err != nil {
		return eval.Case{}, err
	}
	if trace.Owner != opts.Owner || trace.SessionID != sessionID {
		return eval.Case{}, api.ErrForbidden
	}
	if strings.TrimSpace(trace.Prompt) == "" || strings.TrimSpace(trace.Answer) == "" {
		return eval.Case{}, fmt.Errorf("%w: session has no complete text turn", api.ErrConflict)
	}
	if len(trace.Participants) != 0 && len(trace.Participants) != len(trace.History)+1 {
		return eval.Case{}, api.ErrInvalid
	}
	for _, p := range slices.Concat(trace.Participants, trace.OtherSpeakers) {
		if p != nil && p.Validate() != nil {
			return eval.Case{}, api.ErrInvalid
		}
	}
	alias, err := aliases(trace)
	if err != nil {
		return eval.Case{}, err
	}
	clean := func(s string) string {
		s = RedactSecretsAndPII(s)
		for _, pattern := range opts.AdditionalRedactions {
			if pattern != nil {
				s = pattern.ReplaceAllLiteralString(s, "[redacted]")
			}
		}
		return alias.replace(s)
	}
	cleanNames := func(names []string) []string {
		if names == nil {
			return nil
		}
		out := make([]string, 0, len(names))
		for _, name := range names {
			if identifier.MatchString(name) && clean(name) == name {
				out = append(out, name)
			}
		}
		slices.Sort(out)
		return slices.Compact(out)
	}
	type memory struct {
		Text string `json:"text"`
	}
	in := struct {
		State
		Scenario             string              `json:"scenario"`
		History              []AttributedMessage `json:"history"`
		PromptSpeaker        *Speaker            `json:"prompt_speaker,omitempty"`
		Prompt               string              `json:"prompt"`
		FailedAttemptSummary string              `json:"failed_attempt_summary,omitempty"`
		HumanCorrection      string              `json:"human_correction,omitempty"`
		Memories             []memory            `json:"initial_memories"`
		Tools                []string            `json:"tools"`
		Skills               []string            `json:"skills"`
		Overrides            Overrides           `json:"overrides"`
	}{Scenario: "harvested", History: []AttributedMessage{}, Prompt: clean(trace.Prompt), Memories: []memory{}, Tools: cleanNames(trace.Tools), Skills: cleanNames(trace.Skills), Overrides: trace.Overrides}
	in.State, err = trace.State.cleaned(clean, cleanNames)
	if err != nil {
		return eval.Case{}, err
	}
	if len(trace.Participants) > 0 {
		in.PromptSpeaker = alias.speaker(trace.Participants[len(trace.History)])
	}
	grader := "exact"
	if cf := trace.Counterfactual; cf != nil {
		grader = "rubric"
		in.FailedAttemptSummary = truncateText(clean(cf.FailedAttemptSummary), 4<<10)
		in.HumanCorrection = truncateText(clean(cf.HumanCorrection), 8<<10)
		if !portableText(in.FailedAttemptSummary, 4<<10) || !portableText(in.HumanCorrection, 8<<10) ||
			!portableText(in.Prompt, 64<<10) || !portableText(clean(trace.Answer), 64<<10) {
			return eval.Case{}, api.ErrInvalid
		}
	}
	if !portableText(in.Prompt, 128<<10) || len(trace.History) > 4096 {
		return eval.Case{}, api.ErrInvalid
	}
	for i, m := range trace.History {
		text := clean(m.Text)
		if (m.Role != api.User && m.Role != api.Assistant) || !portableText(text, 128<<10) {
			return eval.Case{}, api.ErrInvalid
		}
		var speaker *Speaker
		if len(trace.Participants) > 0 {
			speaker = alias.speaker(trace.Participants[i])
		}
		in.History = append(in.History, AttributedMessage{Message{m.Role, text}, speaker})
	}
	seen := map[string]bool{}
	for _, fact := range trace.Memories {
		if text := clean(strings.TrimSpace(fact)); text != "" && !seen[text] {
			if len(in.Memories) >= 256 || !portableText(text, 65535) {
				return eval.Case{}, api.ErrInvalid
			}
			in.Memories = append(in.Memories, memory{text})
			seen[text] = true
		}
	}
	if err := api.ValidateDisabledMiddleware(in.Overrides.DisabledMiddleware); err != nil {
		return eval.Case{}, err
	}
	if in.Agent != nil && len(in.Agent.DisabledMiddleware) > 0 {
		// Include inherited exclusions not repeated in an individual run request.
		in.Overrides.DisabledMiddleware = in.Agent.DisabledMiddleware
	}
	in.Overrides.DisabledMiddleware = cleanMiddleware(in.Overrides.DisabledMiddleware, clean)
	in.Overrides.ToolNames = cleanNames(in.Overrides.ToolNames)
	in.Overrides.SkillNames = cleanNames(in.Overrides.SkillNames)
	for _, name := range []*string{&in.Overrides.Model, &in.Overrides.ModelRole} {
		if len(*name) > 128 || !modelName.MatchString(*name) || clean(*name) != *name {
			*name = ""
		}
	}
	input, err := json.Marshal(in)
	if err != nil {
		return eval.Case{}, err
	}
	expected, err := json.Marshal(struct {
		Answer string `json:"answer"`
	}{clean(trace.Answer)})
	if grader == "rubric" {
		expected, err = json.Marshal(struct {
			Rubric          string `json:"rubric"`
			ReferenceAnswer string `json:"reference_answer"`
		}{
			"Fulfill the original request and the human correction. Use the corrected answer as a reference for substantive requirements. Give no credit for repeating the failed approach.",
			clean(trace.Answer),
		})
	}
	if err != nil {
		return eval.Case{}, err
	}
	hash := sha256.New()
	hash.Write(input)
	hash.Write([]byte{0})
	hash.Write(expected)
	c := eval.Case{ID: fmt.Sprintf("harvest-%x", hash.Sum(nil)[:16]), Revision: 1, Category: "harvested", Grader: grader, Input: input, Expected: expected}
	// Match the suite loader's scanner limit, leaving room for the newline.
	line, err := json.Marshal(c)
	if err != nil {
		return eval.Case{}, err
	}
	if len(line)+1 > 2<<20 {
		return eval.Case{}, fmt.Errorf("%w: case exceeds JSONL record limit", api.ErrInvalid)
	}
	return c, nil
}

func truncateText(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	for !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit]
}

func cleanMiddleware(ids []string, clean func(string) string) []string {
	out := slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return clean(id) != id })
	slices.Sort(out)
	return out
}

func portableText(s string, limit int) bool {
	return s != "" && len(s) <= limit && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
