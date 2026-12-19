package memstore

import (
	"encoding/json"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// SetWebhookCapture installs the development queue's local enqueue operation.
// The callback runs inside the commit lock and must never perform network I/O.
func (m *Memory) SetWebhookCapture(f func(wire.Event)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.captureWebhook = f
}

func (m *Memory) captureRunWebhook(h *history, r contracts.Run) {
	if r.Kind == contracts.KindMemoryWeave || m.captureWebhook == nil || h.session.AppID == "" {
		return
	}
	compartment, err := traffic.ForOwner(r.Owner.TenantID, r.Owner.UserID)
	if err != nil || h.session.Owner != r.Owner ||
		compartment.Class == traffic.DrillShadow && compartment.AppID != h.session.AppID ||
		compartment.Class == traffic.Live && traffic.Reserved(h.session.AppID) {
		return
	}
	var typ string
	switch r.Status {
	case contracts.RunCompleted:
		typ = "run.completed"
		if r.IsProactive() {
			typ = "proactive.message"
		}
	case contracts.RunFailed, contracts.RunQuarantined:
		typ = "run.failed"
	case contracts.RunCanceled:
		typ = "run.canceled"
	case contracts.RunWaitingUserInput:
		typ = "interaction.ask_user"
	case contracts.RunWaitingApproval:
		typ = "interaction.hitl_required"
	default:
		return
	}
	hops := 1
	if seq := r.OriginEventSeq; seq > 0 && seq <= uint64(len(h.events)) {
		hops = h.events[seq-1].BotHopCount + 1
	}
	room, message := h.session.ExternalSessionKey, r.TriggerExternalMessageID
	p := map[string]any{"status": r.Status}
	if room == "" {
		p["delegated"] = true
		p["parent_session_id"] = h.session.ParentSessionID
		child := h
		for room == "" {
			parent := m.sessions[child.session.ParentSessionID]
			origin, ok := m.byEvent[child.session.SpawnedFromEventID]
			if parent == nil || !ok || origin.SessionID != parent.session.ID || parent.session.AppID != h.session.AppID || parent.session.Owner != r.Owner {
				return
			}
			room = parent.session.ExternalSessionKey
			message = origin.ExternalMessageID
			hops = origin.BotHopCount + 1
			child = parent
		}
	}
	p["bot_hop_count"] = hops
	switch r.Status {
	case contracts.RunFailed:
		p["code"] = r.LastError
	case contracts.RunQuarantined:
		p["code"] = "poison_pill"
	case contracts.RunCompleted:
		for i := len(h.stream) - 1; i >= 0; i-- {
			e := h.stream[i]
			if e.RunID != r.ID || e.Type != "turn.completed" {
				continue
			}
			var v struct {
				ID string `json:"event_id"`
			}
			if json.Unmarshal(e.Data, &v) == nil {
				if result, ok := m.byEvent[v.ID]; ok && result.SessionID == h.session.ID && result.Role == api.Assistant {
					p["event_id"] = v.ID
					p["text"] = result.Text
					p["bot_hop_count"] = max(hops, result.BotHopCount)
					if result.ExternalMessageID != "" {
						p["external_message_id"] = result.ExternalMessageID
					}
				}
			}
			break
		}
	case contracts.RunWaitingApproval, contracts.RunWaitingUserInput:
		if i := r.InteractionView(); i != nil {
			// Interaction is the public, owner-authorized approval/question view.
			b, _ := json.Marshal(i)
			var extra map[string]json.RawMessage
			_ = json.Unmarshal(b, &extra)
			for k, v := range extra {
				p[k] = v
			}
		}
	}
	b, _ := json.Marshal(p)
	parent, state := r.InvocationTrace()
	m.captureWebhook(wire.Event{
		ID: contracts.NewID(), AppID: h.session.AppID, AgentID: h.session.AgentID, SessionID: r.SessionID,
		ExternalSessionKey: room, TriggerExternalMessageID: message, RunID: r.ID,
		Type: typ, Payload: b, CreatedAt: time.Now().UTC(), TraceParent: parent, TraceState: state,
		TrafficClass: compartment.Class, DrillID: compartment.DrillID,
	})
}
