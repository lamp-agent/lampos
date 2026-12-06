package graders

import (
	"context"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

type MemoryEvolutionGrader struct{}

func (MemoryEvolutionGrader) GradeEpisode(ctx context.Context, c eval.Case, r eval.EpisodeResult) (eval.Grade, error) {
	if err := ctx.Err(); err != nil {
		return eval.Grade{}, err
	}
	var want struct {
		Before string `json:"before"`
		After  string `json:"after"`
	}
	if err := decode(c.Expected, &want, true); err != nil {
		return eval.Grade{}, err
	}
	if want.Before == "" || want.After == "" || want.Before == want.After {
		return eval.Grade{}, api.ErrInvalid
	}
	var seen eval.MemoryEvolutionEvidence
	if err := decode(r.Output, &seen, true); err != nil {
		return eval.Grade{}, err
	}
	var old, now eval.MemoryEvolutionFact
	for _, f := range seen.History {
		switch f.Content {
		case want.Before:
			old = f
		case want.After:
			now = f
		}
	}
	active := len(seen.Active) == 1 && seen.Active[0] == now && now.ID != "" && !now.Superseded && now.SupersededBy == ""
	fromSeparateSessions := old.SourceSession != "" && now.SourceSession != "" && old.SourceSession != now.SourceSession && seen.QuerySession != "" && seen.QuerySession != old.SourceSession && seen.QuerySession != now.SourceSession
	prompt := strings.Join(seen.PromptFacts, "\n")
	return checksGrade(map[string]bool{
		"active_fact":          active,
		"supersession_chain":   len(seen.History) == 2 && old.ID != "" && old.ID != now.ID && old.Superseded && old.SupersededBy == now.ID,
		"source_intervals":     fromSeparateSessions && old.SourceStart > 0 && old.SourceStart <= old.SourceEnd && now.SourceStart > 0 && now.SourceStart <= now.SourceEnd,
		"core_current":         len(seen.Core) == 1 && seen.Core[0] == want.After,
		"episodic_history":     len(seen.Digests) == 2 && strings.Contains(seen.Digests[0], want.Before) && strings.Contains(seen.Digests[1], want.After),
		"fresh_session_prompt": seen.QueryPromptObserved && !seen.StaleFactInPrompt && strings.Contains(prompt, want.After) && !strings.Contains(prompt, want.Before),
		"answer":               seen.Answer == want.After,
	})
}
