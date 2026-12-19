package memstore

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// The public webhook envelope omits private routing and trace metadata.
// The shared checkpoint retains it for scoped receipt inspection.
type drillWebhookReceipt struct {
	Event       wire.Event
	Class       traffic.Class
	DrillID     string
	TraceParent string `json:",omitempty"`
	TraceState  string `json:",omitempty"`
}

func (m *Memory) captureSharedDrillWebhooks(c traffic.Compartment) {
	if c.AppID == "" {
		return
	}
	// captureRunWebhook calls this under the run commit lock after deriving
	// provenance from the session. A shadow webhook has no external target.
	m.captureWebhook = func(e wire.Event) {
		if e.TrafficClass == traffic.DrillShadow && e.DrillID == c.DrillID && e.AppID == c.AppID {
			m.drillWebhooks = append(m.drillWebhooks, drillWebhookReceipt{
				Event: e, Class: e.TrafficClass, DrillID: e.DrillID, TraceParent: e.TraceParent, TraceState: e.TraceState,
			})
		}
	}
}

func (m *Memory) restoreDrillWebhooks(c traffic.Compartment, receipts []drillWebhookReceipt) error {
	seen := make(map[string]bool, len(receipts))
	for _, receipt := range receipts {
		e := receipt.Event
		run, ok := m.runs[e.RunID]
		h := m.sessions[e.SessionID]
		if c.AppID == "" || receipt.Class != traffic.DrillShadow || receipt.DrillID != c.DrillID ||
			!ok || run.SessionID != e.SessionID || h == nil || e.AppID != c.AppID || h.session.AppID != e.AppID ||
			e.AgentID != h.session.AgentID || e.ExternalSessionKey != h.session.ExternalSessionKey ||
			!contracts.ValidID(e.ID) || seen[e.ID] || e.CreatedAt.IsZero() || !json.Valid(e.Payload) {
			return api.ErrForbidden
		}
		seen[e.ID] = true
	}
	m.drillWebhooks = receipts
	return nil
}

// DrillWebhooks returns immutable captured events for private inspection by
// the exact shadow compartment and session.
func (m *Memory) DrillWebhooks(ctx context.Context, owner api.Scope, sessionID string) ([]wire.Event, error) {
	c, ok := traffic.FromContext(ctx)
	if !ok || c.Class != traffic.DrillShadow || c.AppID == "" || c.TenantID != owner.TenantID || c.UserID != owner.UserID {
		return nil, api.ErrForbidden
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := m.find(owner, sessionID)
	if err != nil || h.session.AppID != c.AppID {
		return nil, api.ErrForbidden
	}
	var out []wire.Event
	for _, receipt := range m.drillWebhooks {
		e := receipt.Event
		if e.SessionID == sessionID {
			e.TrafficClass, e.DrillID = receipt.Class, receipt.DrillID
			e.TraceParent, e.TraceState = receipt.TraceParent, receipt.TraceState
			e.Payload = bytes.Clone(e.Payload)
			out = append(out, e)
		}
	}
	return out, nil
}
