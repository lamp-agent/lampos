package contracts

import (
	"context"
	"errors"

	"github.com/lamp-agent/lampos/api"
)

var (
	ErrSessionWriteLost     = errors.New("session write lock lost")
	ErrSessionWriteCapacity = errors.New("session write connection wait limit reached")
)

// SessionWriteAdmission serializes operations that must observe a consistent
// session head across model and tool calls. The callback context is canceled
// when the writer loses admission or the caller cancels.
type SessionWriteAdmission interface {
	WithSessionWrite(context.Context, api.Scope, string, func(context.Context) error) error
}
