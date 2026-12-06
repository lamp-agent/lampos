package hands

import (
	"context"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

const (
	LeaseAcquire    = "acquire"
	LeaseRenew      = "renew"
	LeaseRelease    = "release"
	SandboxLeaseTTL = 90 * time.Second
)

type SandboxLeaseRequest struct {
	SessionID string `json:"session_id"`
	RunID     string `json:"run_id"`
	Epoch     uint64 `json:"lease_epoch"`
}

func (r SandboxLeaseRequest) Validate(action string) error {
	if action != LeaseAcquire && action != LeaseRenew && action != LeaseRelease || r.Epoch == 0 || !ValidSessionID(r.SessionID) {
		return api.ErrInvalid
	}
	if id := r.RunID; id == "" || len(id) > 512 || !utf8.ValidString(id) || strings.TrimSpace(id) != id || strings.ContainsAny(id, "\x00\r\n") {
		return api.ErrInvalid
	}
	return nil
}

// VisitID is unique within the owner's sandbox and disjoint from transient stream visits.
func (r SandboxLeaseRequest) VisitID() string {
	return "run-" + affinityHash(r.SessionID, r.RunID, strconv.FormatUint(r.Epoch, 10))
}

func (c *Client) SandboxLease(ctx context.Context, owner api.Scope, action string, q SandboxLeaseRequest) error {
	if err := q.Validate(action); err != nil {
		return err
	}
	return c.callScoped(ctx, owner, q.SessionID, "v1/hands/sandbox-lease/"+action, q, &struct{}{})
}
