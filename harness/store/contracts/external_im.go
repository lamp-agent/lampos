package contracts

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wirecanvas "github.com/lamp-agent/lampos/api/canvas"
	"github.com/lamp-agent/lampos/harness"
)

const (
	IngestOnly          = "INGEST_ONLY"
	TriggerRun          = "TRIGGER_RUN"
	PlatformEventPrefix = "lamp:event:"
)

type ExternalMessage struct {
	DrillBinding                                                     string                `json:"-"`
	UntrustedInterop                                                 bool                  `json:"-"`
	CanvasSelection                                                  *wirecanvas.Selection `json:"canvas_selection,omitempty"`
	Owner                                                            api.Scope
	AppID, AgentID, SessionID, ExternalSessionKey, ExternalMessageID string
	Text, Topology, DeliveryMode                                     string
	Participant                                                      api.Participant
	BotHopCount, MaxBotHops, ExpectedVersion                         int
	// EffectiveVersion fences the current profile resolved by the runtime.
	// ExpectedVersion is the caller's optional precondition and retry intent.
	EffectiveVersion int
	UpsertSession    bool
	Images           []api.Attachment
	Overrides        json.RawMessage
}

type IngressReceipt struct {
	SessionID    string               `json:"session_id"`
	EventID      string               `json:"event_id"`
	Seq          uint64               `json:"seq_no"`
	RunID        string               `json:"run_id,omitempty"`
	DeliveryMode string               `json:"delivery_mode"`
	Duplicate    bool                 `json:"duplicate"`
	Event        harness.SessionEvent `json:"-"`
}

type ExternalIngress interface {
	Ingress(context.Context, ExternalMessage) (IngressReceipt, error)
	LookupIngressReceipt(context.Context, ExternalMessage) (IngressReceipt, bool, error)
}

// ExternalSessionID provides the scoped writer key even before lazy creation.
func ExternalSessionID(appID, agentID, key string) string {
	return SteerID("external-room", api.Scope{TenantID: appID, UserID: agentID}, key, "")
}

// ExternalRunID binds the same execution to ingress retries and to the
// private worker's authenticated drill grant before the run can be claimed.
func ExternalRunID(owner api.Scope, sessionID, messageID string) string {
	return SteerID("external-run", owner, sessionID, messageID)
}

func (m *ExternalMessage) Normalize() error {
	if api.IsSystemAgentID(m.AgentID) {
		return api.ErrUnauthorizedForAgent
	}
	if m.Owner.Validate() != nil || !api.ValidAgentID(m.AgentID) || !api.ValidExternalID(m.AppID) ||
		!api.ValidExternalID(m.ExternalMessageID) || strings.HasPrefix(m.ExternalMessageID, PlatformEventPrefix) || m.Participant.Validate() != nil {
		return api.ErrInvalid
	}
	if m.BotHopCount < 0 || m.BotHopCount > 65535 || m.MaxBotHops < 0 || m.MaxBotHops > 65534 || m.ExpectedVersion < 0 || m.EffectiveVersion < 0 ||
		!validTurnText(m.Text) || len(m.Images) > 4 || strings.TrimSpace(m.Text) == "" && len(m.Images) == 0 {
		return api.ErrInvalid
	}
	if m.ExternalSessionKey != "" {
		if !api.ValidExternalID(m.ExternalSessionKey) {
			return api.ErrInvalid
		}
		bound := ExternalSessionID(m.AppID, m.AgentID, m.ExternalSessionKey)
		if m.SessionID != "" && m.SessionID != bound {
			return api.ErrConflict
		}
		m.SessionID = bound
	}
	if !ValidID(m.SessionID) || m.UpsertSession && m.ExternalSessionKey == "" {
		return api.ErrInvalid
	}
	if m.Topology != "" && m.Topology != "DIRECT" && m.Topology != "GROUP" {
		return api.ErrInvalid
	}
	if m.DeliveryMode == "" {
		m.DeliveryMode = TriggerRun
	}
	if m.DeliveryMode != TriggerRun && m.DeliveryMode != IngestOnly {
		return api.ErrInvalid
	}
	if len(m.Overrides) == 0 {
		m.Overrides = json.RawMessage("{}")
	}
	m.Overrides = CanonicalJSON(m.Overrides)
	if !json.Valid(m.Overrides) || m.Overrides[0] != '{' {
		return api.ErrInvalid
	}
	if m.MaxBotHops == 0 {
		m.MaxBotHops = 3
	}
	if len(m.Images) == 0 {
		m.Images = nil
	}
	return nil
}

func PlatformParentID(reply string) string {
	id, ok := strings.CutPrefix(reply, PlatformEventPrefix)
	if !ok || !ValidID(id) {
		return ""
	}
	return id
}

func (m ExternalMessage) Digest() [32]byte {
	b, _ := json.Marshal([]any{m.Participant, m.BotHopCount, m.DeliveryMode, m.Text, m.Images, m.Overrides, m.ExpectedVersion, m.CanvasSelection, m.UntrustedInterop})
	return sha256.Sum256(b)
}

func (m ExternalMessage) MakeEvent(s harness.Session, parentHop int) (harness.SessionEvent, string) {
	hop := m.BotHopCount
	mode := m.DeliveryMode
	if m.Participant.ActorType == "AGENT" {
		// A bot message without usable causal metadata joins the transcript
		// but cannot start a new chain at hop zero.
		if parentHop >= 0 {
			hop = max(hop, min(parentHop+1, 65535))
		}
		if hop == 0 {
			mode = IngestOnly
		}
	}
	if hop >= m.MaxBotHops {
		mode = IngestOnly
	}
	e := harness.SessionEvent{ID: SteerID("external-event", s.Owner, s.ID, m.ExternalMessageID), SessionID: s.ID, DotID: s.DotID, Owner: s.Owner,
		Role: api.User, Modality: api.Text, Text: m.Text, Media: m.Images, Participant: &m.Participant, ExternalMessageID: m.ExternalMessageID, BotHopCount: hop}
	if len(e.Media) > 0 {
		e.Modality = api.Image
	}
	if m.UntrustedInterop {
		e.Tool, _ = json.Marshal(map[string]string{"lamp_untrusted_source": harness.InteropSource})
	}
	return e, mode
}

func (m ExternalMessage) MakeRun(s harness.Session, e harness.SessionEvent) (Run, error) {
	body, err := json.Marshal(struct {
		DrillBinding     string `json:"drill_binding,omitempty"`
		UntrustedInterop bool   `json:"untrusted_interop,omitempty"`
		Text             string
		Images           []api.Attachment
		Participant      api.Participant       `json:"participant"`
		BotHopCount      int                   `json:"bot_hop_count"`
		CanvasSelection  *wirecanvas.Selection `json:"canvas_selection,omitempty"`
	}{m.DrillBinding, m.UntrustedInterop, m.Text, m.Images, m.Participant, e.BotHopCount, m.CanvasSelection})
	if err != nil {
		return Run{}, err
	}
	r, err := NewRun(Run{ID: ExternalRunID(s.Owner, s.ID, m.ExternalMessageID), Owner: s.Owner, SessionID: s.ID, DotID: s.DotID, Input: body, Overrides: m.Overrides})
	if err == nil {
		r.OriginEventSeq = e.Seq
		r.BotHopCount = e.BotHopCount
		r.AgentVersion, r.BoundAgentID = s.AgentVersion, s.AgentID
		r.TriggerExternalMessageID = e.ExternalMessageID
	}
	return r, err
}

func CheckSessionParticipant(ctx context.Context, room harness.Session, lookup func(context.Context, harness.Session, api.Participant) (bool, error)) error {
	if room.AppID == "" {
		if strings.HasPrefix(room.Owner.TenantID, "app.") {
			return api.ErrForbidden
		}
		return nil
	}
	p, ok := api.InitiatingParticipant(ctx)
	if !ok || !api.ValidExternalID(p.ActorID) || room.Owner.TenantID != "app."+room.AppID {
		return api.ErrForbidden
	}
	if p.ActorType == "" {
		p.ActorType = "HUMAN"
	}
	if p.ActorType != "HUMAN" && p.ActorType != "AGENT" && p.ActorType != "SYSTEM" {
		return api.ErrForbidden
	}
	if lookup == nil {
		return api.ErrForbidden
	}
	yes, err := lookup(ctx, room, p)
	if err != nil {
		return err
	}
	if !yes {
		return api.ErrForbidden
	}
	return nil
}
