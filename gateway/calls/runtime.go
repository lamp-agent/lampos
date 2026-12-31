package calls

import (
	"context"
	"net/http"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/internalrpc"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/engine"
	"github.com/lamp-agent/lampos/harness/memory"
)

type Repository interface {
	harness.AgentMemoryStore
	Get(context.Context, api.Scope, string) (harness.Session, error)
	History(context.Context, api.Scope, string, uint64, int) ([]harness.SessionEvent, error)
	AppendEvent(context.Context, harness.SessionEvent, uint64) (harness.SessionEvent, error)
	BeginJobMutation(context.Context, api.Scope, string, string) error
	FinishJobMutation(context.Context, api.Scope, string, string) error
}

type Kernel interface {
	ResolveExecutionSpec(context.Context, harness.Session, engine.RunOverrides) (engine.HarnessProfile, error)
	CallTaskStatus(context.Context, harness.Session, string) (engine.CallTaskStatus, error)
}

// Runtime handles call RPCs after the gateway has verified the calling service.
// The runtime resolves the session and checks its current grants on each request.
type Runtime struct {
	Repo           Repository
	Kernel         Kernel
	Artifacts      artifacts.Store
	GuardOrgRole   func(context.Context, api.Scope, string) error
	AuthorizeMedia func(context.Context, api.Scope, string) error
	HybridSearch   func(context.Context, harness.Session, bool, memory.Query) ([]harness.Memory, error)

	Admission engine.SessionWriteAdmission
	Compact   func(context.Context, harness.Session, engine.HarnessProfile) error
	Failure   func(error) *internalrpc.Failure
	Fail      func(http.ResponseWriter, error)
	WriteJSON func(http.ResponseWriter, int, any)
}
