// Package harness enforces durable agent and session invariants.
package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

const DefaultAgentID = api.DefaultAgentID

type Kind string

const (
	Primary Kind = "PRIMARY_DOT"
	Task    Kind = "TASK_SUBSESSION"
)

type Dot struct {
	ID    string
	Owner api.Scope
}

type Session struct {
	AppID, ExternalSessionKey, Topology string
	// DelegationCeiling is the immutable, JSON-encoded grant recorded at child creation.
	DelegationCeiling                                                    string
	AgentID                                                              string
	AgentVersion                                                         int // Effective version on a resolved session.
	SpecialistVersion                                                    int // Explicit system pin. Zero follows the active release.
	ID, DotID, ParentSessionID, SpawnedFromEventID, LatestSummaryEventID string
	Title                                                                string
	Owner                                                                api.Scope
	Kind                                                                 Kind
	LastSeq                                                              uint64
	ForkedFromSessionID                                                  string
	ForkPointSeqNo, LineageRevision                                      uint64
	ActiveHeadSeqNo                                                      *uint64

	// ForkProfileKind records the root session's deployment profile for a conversation fork.
	ForkProfileKind Kind
}

// ProfileKind selects deployment limits and grants independently of whether
// this conversation is stored as an archivable task.
func (s Session) ProfileKind() Kind {
	if s.ForkedFromSessionID != "" {
		return s.ForkProfileKind
	}
	return s.Kind
}

// ActiveHead is the visible boundary. LastSeq remains the allocation watermark
// so a new event can never reuse the sequence of an inactive event.
func (s Session) ActiveHead() uint64 {
	if s.ActiveHeadSeqNo != nil {
		return *s.ActiveHeadSeqNo
	}
	return s.LastSeq
}

type toolSessionKey struct{}

// WithToolSession carries the authorized session into sandbox transports.
func WithToolSession(ctx context.Context, s Session) context.Context {
	return context.WithValue(ctx, toolSessionKey{}, s)
}

func ToolSession(ctx context.Context, owner api.Scope) (Session, error) {
	s, ok := ctx.Value(toolSessionKey{}).(Session)
	if !ok {
		return Session{}, nil
	}
	if s.Owner != owner || s.ID == "" {
		return Session{}, api.ErrForbidden
	}
	return s, nil
}

func (d Dot) Validate() error {
	if d.ID == "" {
		return fmt.Errorf("%w: dot ID", api.ErrInvalid)
	}
	return d.Owner.Validate()
}

// AgentReference is the canonical registry key for a session. Channel aliases
// resolve to the same key as their bare ID, while explicit pins stay distinct.
func (s Session) AgentReference() string {
	if s.SpecialistVersion != 0 {
		return s.AgentID + "@v" + strconv.Itoa(s.SpecialistVersion)
	}
	return s.AgentID
}

func (s Session) Validate() error {
	if s.SpecialistVersion != 0 && s.AgentVersion != s.SpecialistVersion {
		return fmt.Errorf("%w: mismatched specialist pin", api.ErrInvalid)
	}
	if _, _, err := api.NormalizeAgentRef(s.AgentID, s.AgentVersion); err != nil {
		return fmt.Errorf("%w: session agent and version", api.ErrInvalid)
	}
	return s.ValidateIdentity()
}

// ValidateIdentity checks the canonical session fields. The current agent
// revision is a registry projection and is not part of stored history.
func (s Session) ValidateIdentity() error {
	if err := s.Owner.Validate(); err != nil {
		return err
	}
	if s.ID == "" || s.DotID == "" || (s.Kind != Primary && s.Kind != Task) {
		return fmt.Errorf("%w: session identity or kind", api.ErrInvalid)
	}
	if s.SpecialistVersion < 0 || s.SpecialistVersion > math.MaxInt32 || (s.SpecialistVersion != 0 && !api.IsSystemAgentID(s.AgentID)) || (api.IsSystemAgentID(s.AgentID) && (s.Kind != Task || s.ParentSessionID == "")) {
		return fmt.Errorf("%w: specialist assignment", api.ErrInvalid)
	}
	if !api.ValidAgentID(s.AgentID) {
		return fmt.Errorf("%w: session agent", api.ErrInvalid)
	}
	if s.DelegationCeiling != "" {
		raw := strings.TrimSpace(s.DelegationCeiling)
		if s.ParentSessionID == "" || len(s.DelegationCeiling) > 256<<10 || raw == "" || raw[0] != '{' || !json.Valid([]byte(raw)) {
			return fmt.Errorf("%w: child delegation ceiling", api.ErrInvalid)
		}
	}
	hasParent := s.ParentSessionID != ""
	hasOrigin := s.SpawnedFromEventID != ""
	if s.Topology != "" && s.Topology != "DIRECT" && s.Topology != "GROUP" ||
		s.Topology == "GROUP" && s.ExternalSessionKey == "" ||
		s.ExternalSessionKey != "" && (!api.ValidExternalID(s.ExternalSessionKey) || s.AppID == "" || hasParent) ||
		s.AppID != "" && (!api.ValidExternalID(s.AppID) || s.Kind != Task || !hasParent && s.ExternalSessionKey == "") {
		return fmt.Errorf("%w: external room identity", api.ErrInvalid)
	}
	if s.ForkedFromSessionID == "" && s.ForkProfileKind != "" || s.ForkedFromSessionID != "" && s.ForkProfileKind != Primary && s.ForkProfileKind != Task {
		return fmt.Errorf("%w: invalid fork profile", api.ErrInvalid)
	}
	if s.ActiveHead() > s.LastSeq || s.ForkPointSeqNo > s.LastSeq || s.ForkedFromSessionID == s.ID || (s.ForkedFromSessionID == "" && s.ForkPointSeqNo != 0) || s.ForkedFromSessionID != "" && s.Kind != Task {
		return fmt.Errorf("%w: invalid fork boundaries", api.ErrInvalid)
	}
	if s.ID == s.ParentSessionID || hasParent != hasOrigin || (s.Kind == Primary && hasParent) {
		return fmt.Errorf("%w: lineage", api.ErrInvalid)
	}
	return nil
}

// Bootstrap creates the primary value. The store commits user, Dot and primary atomically.
func Bootstrap(d Dot, id string) (Session, error) {
	if err := d.Validate(); err != nil {
		return Session{}, err
	}
	s := Session{ID: id, DotID: d.ID, Owner: d.Owner, Kind: Primary, Topology: "DIRECT", AgentID: DefaultAgentID, AgentVersion: 1}
	return s, s.Validate()
}

func Manual(d Dot, id string, kind Kind) (Session, error) {
	if kind != Task {
		return Session{}, fmt.Errorf("%w: manual kind %s", api.ErrForbidden, kind)
	}
	if err := d.Validate(); err != nil {
		return Session{}, err
	}
	s := Session{ID: id, DotID: d.ID, Owner: d.Owner, Kind: Task, Topology: "DIRECT", AgentID: DefaultAgentID, AgentVersion: 1}
	return s, s.Validate()
}

func Spawn(parent Session, origin SessionEvent, id string) (Session, error) {
	if err := parent.Validate(); err != nil {
		return Session{}, err
	}
	if origin.SourceSessionID != "" || origin.SessionID != parent.ID || origin.Owner != parent.Owner || origin.DotID != parent.DotID || origin.ID == "" || origin.Seq == 0 || origin.Seq > parent.ActiveHead() {
		return Session{}, fmt.Errorf("%w: origin outside committed parent history", api.ErrInvalid)
	}
	s := Session{ID: id, DotID: parent.DotID, Owner: parent.Owner, Kind: Task, AppID: parent.AppID, Topology: "DIRECT", AgentID: parent.AgentID, AgentVersion: parent.AgentVersion, SpecialistVersion: parent.SpecialistVersion, ParentSessionID: parent.ID, SpawnedFromEventID: origin.ID}
	return s, s.Validate()
}

func (s Session) CanDelete() error {
	if err := s.ValidateIdentity(); err != nil {
		return err
	}
	if s.Kind == Primary {
		return fmt.Errorf("%w: primary session is permanent", api.ErrForbidden)
	}
	return nil
}

type CallTurn struct {
	CallID, TurnID string
	// Nil means no first-audio observation. A measured duration can round to zero.
	TTFAMs *int64 `json:",omitempty"`
}

func (c *CallTurn) Clone() *CallTurn {
	if c == nil {
		return nil
	}
	v := *c
	if c.TTFAMs != nil {
		ms := *c.TTFAMs
		v.TTFAMs = &ms
	}
	return &v
}

var callMediaURI = regexp.MustCompile(`^artifact://[a-f0-9]{8}-[a-f0-9]{4}-8[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$`)

type SessionEvent struct {
	SourceSessionID            string           `json:"source_session_id,omitempty"`
	ExpectedLineageRevision    *uint64          `json:"-"`
	Participant                *api.Participant `json:"participant,omitempty"`
	ExternalMessageID          string           `json:"external_message_id,omitempty"`
	BotHopCount                int              `json:"bot_hop_count,omitempty"`
	Subtype                    string           `json:"subtype,omitempty"`
	ID, DotID, SessionID, Text string
	Owner                      api.Scope
	Seq                        uint64
	// CoveredThrough is the inclusive raw event sequence represented by a compaction summary.
	CoveredThrough            uint64
	Modality                  api.Modality
	Role                      api.Role
	Media                     []api.Attachment
	Tool                      json.RawMessage
	Call                      *CallTurn
	InputTokens, OutputTokens uint64
	CachedPromptTokens        uint64 `json:"cached_prompt_tokens,omitempty"`
}

// ValidateNext checks the transaction's locked session head. The store owns sequence assignment.
func (e SessionEvent) ValidateNext(s Session) error {
	if e.CachedPromptTokens > e.InputTokens {
		return fmt.Errorf("%w: cached tokens exceed input tokens", api.ErrInvalid)
	}
	if s.AppID == "" && (e.Participant != nil || e.BotHopCount != 0 || e.ExternalMessageID != "") ||
		e.Participant != nil && e.Participant.Validate() != nil || e.BotHopCount < 0 || e.BotHopCount > 65535 ||
		e.ExternalMessageID != "" && !api.ValidExternalID(e.ExternalMessageID) {
		return api.ErrInvalid
	}
	if e.Subtype != "" && (e.Subtype != "STEER" || e.Role != api.User || (e.Modality != api.Text && e.Modality != api.Image)) {
		return api.ErrInvalid
	}
	if err := s.ValidateIdentity(); err != nil {
		return err
	}
	if e.ID == "" || e.DotID != s.DotID || e.Owner != s.Owner || e.SessionID != s.ID {
		return fmt.Errorf("%w: event owner/session mismatch", api.ErrInvalid)
	}
	if s.LastSeq == math.MaxUint64 || e.Seq != s.LastSeq+1 {
		return fmt.Errorf("%w: event sequence %d after %d", api.ErrConflict, e.Seq, s.LastSeq)
	}
	switch e.Role {
	case api.Assistant, api.User, api.System, api.Tool:
	default:
		return fmt.Errorf("%w: event role", api.ErrInvalid)
	}
	if e.Call != nil {
		if e.Call.TTFAMs != nil && (*e.Call.TTFAMs < 0 || e.Role != api.Assistant) {
			return fmt.Errorf("%w: invalid assistant audio timing", api.ErrInvalid)
		}
		if !utf8.ValidString(e.Call.TurnID) || strings.ContainsRune(e.Call.TurnID, 0) || utf8.RuneCountInString(e.Call.TurnID) > 128 {
			return fmt.Errorf("%w: invalid call turn ID", api.ErrInvalid)
		}
	}
	for _, m := range e.Media {
		callArtifact := (e.Modality == api.AudioCall || e.Modality == api.VideoCall) && callMediaURI.MatchString(m.URI) && (m.MIME == "audio/wav" || e.Modality == api.VideoCall && m.MIME == "image/jpeg")
		if (!strings.HasPrefix(m.URI, "s3://") && !callArtifact) || m.MIME == "" {
			return fmt.Errorf("%w: media reference", api.ErrInvalid)
		}
	}
	valid := false
	switch e.Modality {
	case api.Text, api.SystemEvent:
		valid = strings.TrimSpace(e.Text) != ""
	case api.Summary:
		valid = e.Role == api.System && strings.TrimSpace(e.Text) != ""
	case api.Image:
		for _, a := range e.Media {
			if strings.HasPrefix(a.MIME, "image/") {
				valid = true
				break
			}
		}
	case api.AudioCall, api.VideoCall:
		valid = e.Call != nil && e.Call.CallID != "" && e.Call.TurnID != "" && (e.Role == api.User || e.Role == api.Assistant) && (e.Text != "" || len(e.Media) > 0)
	case api.ToolUse:
		valid = len(e.Tool) > 0 && json.Valid(e.Tool)
	}
	if !valid {
		return fmt.Errorf("%w: payload for %s", api.ErrInvalid, e.Modality)
	}
	return nil
}
