package harvester

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/evaltrace"
)

type Speaker struct {
	Alias string `json:"alias"`
	Type  string `json:"type"`
}

type Canvas struct {
	ID       string `json:"canvas_id"`
	Revision int    `json:"revision"`
	Title    string `json:"title"`
	Kind     string `json:"kind"`
	Language string `json:"language,omitempty"`
	Content  string `json:"content"`
}

type PlanItem struct {
	ID       string `json:"item_id"`
	Title    string `json:"title"`
	Status   string `json:"status"`
	Required bool   `json:"required"`
	Criteria string `json:"acceptance_criteria,omitempty"`
	Note     string `json:"outcome_note,omitempty"`
}

type Plan struct {
	Revision int        `json:"revision"`
	Goal     string     `json:"goal"`
	Items    []PlanItem `json:"items"`
}

type State struct {
	Agent  *evaltrace.AgentConfig `json:"agent_config,omitempty"`
	Canvas []Canvas               `json:"initial_canvases,omitempty"`
	Plan   *Plan                  `json:"initial_plan,omitempty"`
}

// A trace identifies speakers only inside this case. Raw room identifiers,
// display names and physical canvas IDs never become replay credentials.
type exportAliases struct {
	speakers     map[string]Speaker
	pattern      *regexp.Regexp
	replacements map[string]string
}

func aliases(trace Trace) (exportAliases, error) {
	a := exportAliases{speakers: map[string]Speaker{}, replacements: map[string]string{}}
	var literals []string
	add := func(from, to string) {
		from = strings.ToLower(from)
		if from != "" && a.replacements[from] == "" {
			a.replacements[from] = to
			literals = append(literals, from)
		}
	}
	for _, p := range slices.Concat(trace.Participants, trace.OtherSpeakers) {
		if p == nil {
			continue
		}
		key := p.ActorType + "\x00" + p.ActorID
		s, ok := a.speakers[key]
		if !ok {
			s = Speaker{Alias: "speaker-" + strconv.Itoa(len(a.speakers)+1), Type: p.ActorType}
			a.speakers[key] = s
		}
		add(p.ActorID, s.Alias)
		add(p.DisplayName, s.Alias)
		add(p.ReplyToExternalMessageID, "[redacted]")
	}
	for i, c := range trace.State.Canvas {
		add(c.ID, fmt.Sprintf("canvas-%d", i+1))
	}
	if p := trace.State.Plan; p != nil {
		for i, it := range p.Items {
			// A plain plan slug such as "review" is also ordinary prose.
			// Every structured item_id is independently rewritten in cleaned.
			if strings.ContainsAny(it.ID, "-_:0123456789") {
				add(it.ID, fmt.Sprintf("item-%d", i+1))
			}
		}
	}
	for _, id := range []string{trace.SessionID, trace.Owner.TenantID, trace.Owner.UserID} {
		add(id, "[redacted]")
	}
	slices.SortStableFunc(literals, func(a, b string) int { return len(b) - len(a) })
	for i, literal := range literals {
		part := regexp.QuoteMeta(literal)
		if len(literal) < 4 && identityWord.MatchString(literal) {
			part = `\b` + part + `\b`
		}
		literals[i] = part
	}
	// Match once so an actor whose name looks like an alias cannot rewrite
	// another participant's generated pseudonym.
	pattern, err := regexp.Compile("(?i)" + strings.Join(literals, "|"))
	if err != nil {
		return exportAliases{}, fmt.Errorf("%w: too many trace identifiers", api.ErrInvalid)
	}
	a.pattern = pattern
	return a, nil
}

func (a exportAliases) speaker(p *api.Participant) *Speaker {
	if p == nil {
		return nil
	}
	s := a.speakers[p.ActorType+"\x00"+p.ActorID]
	return &s
}

func (a exportAliases) replace(s string) string {
	return a.pattern.ReplaceAllStringFunc(s, func(match string) string {
		if replacement := a.replacements[strings.ToLower(match)]; replacement != "" {
			return replacement
		}
		// Go's Unicode simple case folding also matches compatibility letters.
		return "[redacted]"
	})
}

func (s State) cleaned(clean func(string) string, names func([]string) []string) (State, error) {
	out := State{}
	if s.Agent != nil {
		v := *s.Agent
		if !api.ValidAgentID(v.AgentID) || v.AgentVersion < 1 {
			return out, api.ErrInvalid
		}
		if clean(v.AgentID) != v.AgentID {
			v.AgentID = "captured-agent"
		}
		v.SystemPrompt = clean(v.SystemPrompt)
		v.Persona = clean(v.Persona)
		if err := api.ValidateDisabledMiddleware(v.DisabledMiddleware); err != nil {
			return out, err
		}
		v.DisabledMiddleware = cleanMiddleware(v.DisabledMiddleware, clean)
		v.ToolNames = names(v.ToolNames)
		v.SkillNames = names(v.SkillNames)
		out.Agent = &v
	}
	if len(s.Canvas) > 16 {
		return out, api.ErrInvalid
	}
	for i, d := range s.Canvas {
		d.ID = "canvas-" + strconv.Itoa(i+1)
		d.Title, d.Content, d.Language = clean(d.Title), clean(d.Content), clean(d.Language)
		out.Canvas = append(out.Canvas, d)
	}
	if s.Plan != nil {
		p := Plan{Goal: clean(s.Plan.Goal), Revision: s.Plan.Revision}
		if len(s.Plan.Items) > 32 {
			return out, api.ErrInvalid
		}
		for i, it := range s.Plan.Items {
			it.ID = "item-" + strconv.Itoa(i+1)
			it.Title, it.Criteria, it.Note = clean(it.Title), clean(it.Criteria), clean(it.Note)
			p.Items = append(p.Items, it)
		}
		out.Plan = &p
	}
	return out, out.Validate()
}

func (s *Speaker) Valid() bool {
	return s == nil || (aliasPattern.MatchString(s.Alias) && (s.Type == "HUMAN" || s.Type == "AGENT" || s.Type == "SYSTEM"))
}

var aliasPattern = regexp.MustCompile(`^speaker-[1-9][0-9]{0,3}$`)

func (s State) Validate() error {
	text := func(v string, limit int) bool {
		return len(v) <= limit && utf8.ValidString(v) && !strings.ContainsRune(v, 0)
	}
	if a := s.Agent; a != nil {
		if api.ValidateDisabledMiddleware(a.DisabledMiddleware) != nil || !api.ValidAgentID(a.AgentID) || a.AgentVersion < 1 || !text(a.SystemPrompt, 64<<10) || !text(a.Persona, 16<<10) || a.MaxSteps < 0 || a.MaxSteps > 128 || a.MaxContextTokens < 0 || a.MaxContextTokens > 1<<20 || a.MaxToolConcurrency < 0 || a.MaxToolConcurrency > 32 || a.MaxRecentTurns < 0 || a.MaxRecentTurns > 256 {
			return api.ErrInvalid
		}
		if a.PromptStatus != "session_metadata_only" && (a.PromptStatus != "recorded" || strings.TrimSpace(a.SystemPrompt) == "") {
			return api.ErrInvalid
		}
		for _, names := range [][]string{a.ToolNames, a.SkillNames} {
			for _, name := range names {
				if !identifier.MatchString(name) {
					return api.ErrInvalid
				}
			}
		}
	}
	if len(s.Canvas) > 16 {
		return api.ErrInvalid
	}
	for i, d := range s.Canvas {
		if d.ID != fmt.Sprintf("canvas-%d", i+1) || d.Revision < 1 || !slices.Contains([]string{"markdown", "code", "html", "mermaid", "svg"}, d.Kind) || !text(d.Content, 128<<10) || !text(d.Title, 1024) || !text(d.Language, 128) {
			return api.ErrInvalid
		}
	}
	if p := s.Plan; p != nil {
		if p.Revision < 1 || len(p.Items) < 1 || len(p.Items) > 32 || !portableText(p.Goal, 1024) {
			return api.ErrInvalid
		}
		for i, it := range p.Items {
			if it.ID != fmt.Sprintf("item-%d", i+1) || !portableText(it.Title, 256) || !text(it.Note, 1024) || !text(it.Criteria, 512) || !slices.Contains([]string{"pending", "in_progress", "completed", "skipped", "blocked"}, it.Status) {
				return api.ErrInvalid
			}
		}
	}
	return nil
}
