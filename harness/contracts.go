package harness

import (
	"context"
	"encoding/json"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
	"time"
)

type Window struct {
	LineageRevision uint64
	Summary         *SessionEvent
	Events          []SessionEvent
	Head            uint64
}

type SessionStore interface {
	EnsureDot(context.Context, api.Scope) (Dot, Session, error)
	CreateTask(context.Context, Session) error
	Get(context.Context, api.Scope, string) (Session, error)
	ArchiveTask(context.Context, api.Scope, string) error
	Append(context.Context, SessionEvent, uint64) error // expected previous head
	Recall(context.Context, api.Scope, string) (Window, error)
}

type WindowPolicy struct {
	PrimaryTokens, TaskTokens          int
	PrimaryTurns, TaskTurns, KeepTurns int
}

type ContextCompactor interface {
	// A zero event means the window fits; persist a nonzero summary at the observed head.
	Compact(context.Context, Session, Window, WindowPolicy) (SessionEvent, error)
}

type Memory struct {
	ID, DotID, Fact  string
	AgentID, Scope   string
	Owner            api.Scope
	Citation         string     `json:"citation,omitempty"`
	Kind             string     `json:"memory_kind,omitempty"`
	ValidFrom        time.Time  `json:"valid_from,omitzero"`
	ValidTo          *time.Time `json:"valid_to,omitempty"`
	IngestedAt       *time.Time `json:"ingested_at,omitempty"`
	InvalidatedAt    *time.Time `json:"invalidated_at,omitempty"`
	SupersededAt     *time.Time `json:"superseded_at,omitempty"`
	SupersededByID   string     `json:"superseded_by_id,omitempty"`
	RetractionReason string     `json:"retraction_reason,omitempty"`
	SourceSessionID  string     `json:"source_session_id,omitempty"`
	SourceStart      uint64     `json:"source_start_seq,omitempty"`
	SourceEnd        uint64     `json:"source_end_seq,omitempty"`
}

const UserGlobal = "USER_GLOBAL"
const AgentScoped = "AGENT_SCOPED"

const (
	MemorySemantic   = "SEMANTIC"
	MemoryProcedural = "PROCEDURAL"
	MemoryGraph      = "GRAPH"
)

// AgentMemoryStore selects the current Agent's facts and, when permitted, the
// owner's global facts before applying the result limit.
type AgentMemoryStore interface {
	Put(context.Context, Memory) error
	SearchAgent(context.Context, api.Scope, string, string, bool, string) ([]Memory, error)
}

type ToolRegistry interface {
	List(context.Context, api.Scope) ([]providers.ToolDefinition, error)
	Invoke(context.Context, api.Scope, providers.ToolCall) (json.RawMessage, error)
}

type DispatchMode string

const (
	Immediate DispatchMode = "immediate"
	Queued    DispatchMode = "queued"
)

type SubAgentDispatcher interface {
	Dispatch(context.Context, Session, DispatchMode) (string, error)
	Cancel(context.Context, api.Scope, string) error
}
