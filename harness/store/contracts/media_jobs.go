package contracts

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
)

// A parked run has no worker. Poll leases are independent from run leases.
type MediaJob struct {
	Operation, RunID, SessionID, AgentID, ToolCallID, Route, ProviderJobID string
	Owner                                                                  api.Scope
	AgentVersion, StepNo                                                   int
	PollToken                                                              string
	Attempts                                                               int
	CreatedAt                                                              time.Time
}

type MediaJobStore interface {
	ClaimMediaJob(context.Context, time.Duration) (*MediaJob, error)
	CheckMediaClaim(context.Context, MediaJob) error
	SettleMediaJob(context.Context, MediaJob, json.RawMessage, time.Duration) error
	MediaResult(context.Context, Run, string) (json.RawMessage, error)
}

func ValidMediaJob(j MediaJob, r Run, step RunStep) bool {
	return j.Owner == r.Owner && j.SessionID == r.SessionID && j.RunID == r.ID && api.ValidAgentID(j.AgentID) && j.AgentVersion > 0 && j.StepNo > 0 &&
		len(j.ToolCallID) > 0 && len(j.ToolCallID) <= 256 && api.ValidExternalID(j.Route) && len(j.Route) <= 128 &&
		j.ProviderJobID != "" && len(j.ProviderJobID) <= 256 && !strings.ContainsAny(j.ProviderJobID, "/:?#@% \t\n\r") &&
		j.Operation == api.ToolIdempotencyKey(r.ID, j.StepNo, j.ToolCallID) && step.PendingRemoteJobID == j.Operation && step.Status == RunWaitingRemoteJob && step.WakeAt.IsZero()
}

func ValidMediaSettle(raw json.RawMessage, delay time.Duration) bool {
	return (len(raw) == 0 && delay > 0 && delay <= 5*time.Minute) || (len(raw) > 0 && len(raw) <= 32<<10 && json.Valid(raw) && delay == 0)
}
