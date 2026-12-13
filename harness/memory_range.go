package harness

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
)

// MemoryRange is half open. Evidence time comes from authored session
// events and must never be inferred from the time a background weaver ran.
type MemoryRange struct {
	Axis  string    `json:"axis"`
	From  time.Time `json:"from"`
	Until time.Time `json:"until"`
}

func (r *MemoryRange) Valid() bool {
	if r == nil {
		return true
	}
	return (r.Axis == "valid" || r.Axis == "recorded" || r.Axis == "evidence") &&
		!r.From.IsZero() && r.From.Before(r.Until) && r.Until.Sub(r.From) <= 366*24*time.Hour
}

// TemporalAgentMemoryStore extends the literal lookup used in standalone
// memory mode and on the split realtime connection to Runtime.
type TemporalAgentMemoryStore interface {
	SearchAgentRange(ctx context.Context, owner api.Scope, dot, agent string, global bool, query string, history bool, window *MemoryRange) ([]Memory, error)
}
