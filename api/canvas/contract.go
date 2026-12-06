// Package canvas defines scoped co-editing requests and immutable revisions.
package canvas

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
)

const (
	MaxContent    = 128 << 10
	MaxLines      = 2048
	MaxOperations = 32
	User          = "USER"
	Agent         = "AGENT"
)

type Actor struct {
	Type, ID, AgentID string
	AgentVersion      int
	RunID, WorkerID   string
	LeaseEpoch        uint64
}

type Document struct {
	ID              string    `json:"canvas_id"`
	SessionID       string    `json:"session_id"`
	AgentID         string    `json:"agent_id"`
	Title           string    `json:"title"`
	Kind            string    `json:"kind"`
	Language        string    `json:"language"`
	Content         string    `json:"content"`
	CurrentRevision int       `json:"current_revision"`
	UpdatedBy       string    `json:"updated_by"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

type Operation struct {
	Type        string  `json:"type,omitempty"`
	OldStr      *string `json:"old_str,omitempty"`
	NewStr      *string `json:"new_str,omitempty"`
	StartLine   int     `json:"start_line,omitempty"`
	EndLine     int     `json:"end_line,omitempty"`
	Replacement *string `json:"replacement,omitempty"`
}

type Edit struct {
	Action       string      `json:"action"`
	CanvasID     string      `json:"canvas_id"`
	OperationID  string      `json:"operation_id"`
	Title        string      `json:"title,omitempty"`
	Kind         string      `json:"kind,omitempty"`
	Language     string      `json:"language,omitempty"`
	Content      string      `json:"content,omitempty"`
	PatchSummary string      `json:"patch_summary,omitempty"`
	BaseRevision int         `json:"base_revision,omitempty"`
	Operations   []Operation `json:"operations,omitempty"`
}

type Revision struct {
	Revision     int         `json:"revision"`
	AuthorType   string      `json:"author_type"`
	AuthorID     string      `json:"author_id"`
	PatchSummary string      `json:"patch_summary"`
	Hunks        []Operation `json:"hunks"`
	CreatedAt    time.Time   `json:"created_at"`
}

type Selection struct {
	CanvasID     string `json:"canvas_id"`
	BaseRevision int    `json:"base_revision"`
	StartLine    int    `json:"start_line"`
	EndLine      int    `json:"end_line"`
	SelectedText string `json:"selected_text"`
}

type Conflict struct {
	Code            string   `json:"code"`
	CurrentRevision int      `json:"current_revision"`
	StartLine       int      `json:"start_line"`
	EndLine         int      `json:"end_line"`
	Lines           []string `json:"lines"`
}

func (c *Conflict) Error() string { return "canvas edit conflicts with current revision" }
func (c *Conflict) Unwrap() error { return api.ErrConflict }

type Store interface {
	ReadCanvas(context.Context, api.Scope, string, string, int) (Document, error)
	CanvasHistory(context.Context, api.Scope, string, string, int, int) ([]Revision, error)
	WriteCanvas(context.Context, api.Scope, string, Actor, Edit) (Document, error)
}
