package gateway

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
)

type speculativeWakeKey struct{}
type speculativeWakeGrant struct {
	owner   api.Scope
	request hands.SpeculativeWakeRequest
}

// wakeSpeculatively is called by the runtime's bounded prewarm worker after
// the intent and session checks. Computerd probes current authority again
// before admitting the hold. No run, agent passport or draft crosses this RPC.
func (s *service) wakeSpeculatively(ctx context.Context, session harness.Session, ttl time.Duration) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if ttl == 0 {
		ttl = hands.DefaultSpeculativeHoldTTL
	}
	if ttl < hands.MinSpeculativeHoldTTL || ttl > hands.MaxSpeculativeHoldTTL || session.ValidateIdentity() != nil {
		return false, api.ErrInvalid
	}
	if session.AppID != "" || strings.HasPrefix(session.Owner.TenantID, "app.") {
		return false, api.ErrForbidden
	}
	if s.hands == nil || !s.hands.signed || s.hands.runtimeSigner == nil {
		return false, nil
	}
	client, err := s.hands.forOwner(session.Owner)
	if err != nil {
		return false, err
	}
	q := hands.SpeculativeWakeRequest{
		SessionID: session.ID, AgentID: session.AgentID, AgentVersion: session.AgentVersion, HoldMS: ttl.Milliseconds(),
	}
	ctx = context.WithValue(ctx, speculativeWakeKey{}, speculativeWakeGrant{session.Owner, q})
	accepted, err := client.WakeSpeculatively(ctx, session.Owner, q)
	var status hands.StatusError
	if errors.As(err, &status) && status.Code == http.StatusTooManyRequests {
		return false, nil
	}
	return accepted, err
}
