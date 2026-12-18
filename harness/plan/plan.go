// Package plan holds the versioned progress of one durable Agent run.
package plan

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

const MaxItems = 32

var itemID = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$")

type Item struct {
	ID              string `json:"item_id"`
	Position        int    `json:"position"`
	Title           string `json:"title"`
	Status          string `json:"status"`
	Required        bool   `json:"required"`
	AssignedAgent   string `json:"assigned_agent_id,omitempty"`
	Criteria        string `json:"acceptance_criteria,omitempty"`
	RequiredTool    string `json:"required_tool,omitempty"`
	RequireArtifact bool   `json:"require_artifact,omitempty"`
	Note            string `json:"outcome_note,omitempty"`
}

type Ledger struct {
	SessionID string `json:"session_id"`
	RunID     string `json:"run_id"`
	Revision  int    `json:"revision"`
	Goal      string `json:"goal"`
	Items     []Item `json:"items"`
}

func (l Ledger) Validate() error {
	if l.Revision < 1 || strings.TrimSpace(l.Goal) == "" || len(l.Goal) > 1024 || len(l.Items) == 0 || len(l.Items) > MaxItems {
		return api.ErrInvalid
	}
	seen := map[string]bool{}
	size := len(l.Goal)
	for i, it := range l.Items {
		if !itemID.MatchString(it.ID) || seen[it.ID] || it.Position != i+1 || strings.TrimSpace(it.Title) == "" || len(it.Title) > 256 || len(it.Note) > 1024 || len(it.Criteria) > 512 || len(it.RequiredTool) > 128 || it.AssignedAgent != "" && !api.ValidAgentID(it.AssignedAgent) {
			return api.ErrInvalid
		}
		switch it.Status {
		case "pending", "in_progress", "completed":
		case "blocked", "skipped":
			if strings.TrimSpace(it.Note) == "" {
				return fmt.Errorf("%w: blocked and skipped items require outcome_note", api.ErrInvalid)
			}
		default:
			return api.ErrInvalid
		}
		seen[it.ID] = true
		size += len(it.Title) + len(it.Note) + len(it.Criteria) + len(it.ID)
	}
	if size > 16384 {
		return fmt.Errorf("%w: plan too large", api.ErrInvalid)
	}
	return nil
}

func (l *Ledger) Open() bool {
	return l != nil && slices.ContainsFunc(l.Items, func(it Item) bool { return it.Status == "in_progress" || it.Required && it.Status == "pending" })
}

type WriteItem struct {
	ID              string `json:"item_id"`
	Title           string `json:"title"`
	Status          string `json:"status"`
	Required        *bool  `json:"required"`
	AssignedAgent   string `json:"assigned_agent_id"`
	Criteria        string `json:"acceptance_criteria"`
	RequiredTool    string `json:"required_tool"`
	RequireArtifact bool   `json:"require_artifact"`
	Note            string `json:"outcome_note"`
}
type Write struct {
	Expected int         `json:"expected_revision"`
	Goal     string      `json:"goal"`
	Items    []WriteItem `json:"items"`
}
type Change struct {
	ID     string  `json:"item_id"`
	Status string  `json:"status"`
	Note   *string `json:"outcome_note"`
}
type Update struct {
	Expected int      `json:"expected_revision"`
	Changes  []Change `json:"changes"`
}

func revision(l *Ledger) int {
	if l == nil {
		return 0
	}
	return l.Revision
}

func Replace(current *Ledger, sid, rid string, w Write) (*Ledger, error) {
	if w.Expected != revision(current) {
		return nil, api.ErrConflict
	}
	l := &Ledger{SessionID: sid, RunID: rid, Revision: w.Expected + 1, Goal: w.Goal}
	for i, v := range w.Items {
		status := v.Status
		if status == "" {
			status = "pending"
		}
		l.Items = append(l.Items, Item{ID: v.ID, Position: i + 1, Title: v.Title, Status: status, Required: v.Required == nil || *v.Required, AssignedAgent: v.AssignedAgent, Criteria: v.Criteria, RequiredTool: strings.TrimSpace(v.RequiredTool), RequireArtifact: v.RequireArtifact, Note: v.Note})
	}
	return l, l.Validate()
}
func Modify(current *Ledger, u Update) (*Ledger, error) {
	if current == nil || current.Revision != u.Expected {
		return nil, api.ErrConflict
	}
	if len(u.Changes) == 0 || len(u.Changes) > len(current.Items) {
		return nil, api.ErrInvalid
	}
	out := *current
	out.Revision++
	out.Items = slices.Clone(current.Items)
	seen := map[string]bool{}
	for _, c := range u.Changes {
		i := slices.IndexFunc(out.Items, func(v Item) bool { return v.ID == c.ID })
		if i < 0 || seen[c.ID] || c.Status == "" && c.Note == nil {
			return nil, api.ErrInvalid
		}
		if c.Status != "" {
			out.Items[i].Status = c.Status
		}
		if c.Note != nil {
			out.Items[i].Note = *c.Note
		}
		seen[c.ID] = true
	}
	return &out, out.Validate()
}

func excerpt(s string, max int) string {
	if utf8.RuneCountInString(s) <= max {
		return s
	}
	return string([]rune(s)[:max]) + "…"
}

// Reminder uses escaped JSON so embedded text cannot terminate the wrapper.
func (l Ledger) Reminder(verify bool) string {
	type entry struct {
		ID       string `json:"id"`
		Title    string `json:"title"`
		Status   string `json:"status"`
		Required bool   `json:"required"`
	}
	items := make([]entry, len(l.Items))
	for i, v := range l.Items {
		items[i] = entry{v.ID, excerpt(v.Title, 64), v.Status, v.Required}
	}
	b, _ := json.Marshal(struct {
		Goal  string  `json:"goal"`
		Items []entry `json:"items"`
	}{excerpt(l.Goal, 200), items})
	msg := fmt.Sprintf("<active_plan revision=\"%d\">%s</active_plan>", l.Revision, b)
	if verify {
		msg += "\nVerify the unfinished items before concluding. Complete them or record why an item is blocked or skipped."
	}
	return msg
}
