package contracts

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

// MemorySearchLimit bounds interactive context expansion independently of session size.
const MemorySearchLimit = 50

func ValidateFact(f harness.Memory) error {
	if err := f.Owner.Validate(); err != nil {
		return err
	}
	scope := f.Scope
	if scope != harness.UserGlobal && scope != harness.AgentScoped ||
		scope == harness.UserGlobal && f.AgentID != "" || scope == harness.AgentScoped && !api.ValidAgentID(f.AgentID) {
		return api.ErrInvalid
	}
	if !ValidID(f.ID) || !ValidID(f.DotID) || strings.TrimSpace(f.Fact) == "" || !utf8.ValidString(f.Fact) || len(f.Fact) > 65535 {
		return fmt.Errorf("%w: memory requires UUID identities and a nonempty UTF-8 fact of at most 65535 bytes", api.ErrInvalid)
	}
	// A tool save can cite only its single committed origin. Multi-event
	// ranges are assigned by the separately fenced weaver.
	if f.SourceSessionID != "" || f.SourceStart != 0 || f.SourceEnd != 0 {
		if !ValidID(f.SourceSessionID) || f.SourceStart == 0 || f.SourceStart != f.SourceEnd {
			return api.ErrInvalid
		}
	}
	return nil
}

func CheckFactOrigin(f harness.Memory, s harness.Session, page []harness.SessionEvent) error {
	if s.Owner != f.Owner || s.DotID != f.DotID || s.Topology == "GROUP" || (f.AgentID != "" && s.AgentID != f.AgentID) ||
		len(page) != 1 || page[0].SourceSessionID != "" || page[0].Seq != f.SourceStart {
		return api.ErrForbidden
	}
	if _, trust := page[0].Provenance(s); trust != api.TrustedOwner {
		return api.ErrForbidden
	}
	return nil
}

// Facts and core blocks may be shared by several sessions. The counter
// therefore belongs to the authenticated user, including their tenant.
type MemoryGenerationReader interface {
	MemoryGeneration(context.Context, harness.Session) (uint64, error)
}

// Only the bounded, opaque rank list and hashed token set enter Valkey.
// A cache error is a miss, never a reason to fail a committed turn.
type MemoryRankCache interface {
	LoadMemoryRanks(context.Context, string) []byte
	StoreMemoryRanks(context.Context, string, []byte, time.Duration)
}

const MaxStudioCoreBytes = 4096

type MemoryCoreBlock struct {
	Scope      string `json:"scope"`
	AgentID    string `json:"agent_id"`
	Content    string `json:"content"`
	Version    int    `json:"version"`
	TokenCount int    `json:"token_count"`
}

type MemoryGraphEntity struct {
	ID            string  `json:"id"`
	CanonicalName string  `json:"canonical_name"`
	EntityType    string  `json:"entity_type"`
	Summary       string  `json:"summary"`
	Salience      float64 `json:"salience"`
	Scope         string  `json:"scope"`
	AgentID       string  `json:"agent_id,omitempty"`
}

type MemoryGraphEdge struct {
	ID             string     `json:"id"`
	SourceEntityID string     `json:"source_entity_id"`
	TargetEntityID string     `json:"target_entity_id"`
	Relation       string     `json:"relation"`
	Fact           string     `json:"fact"`
	Weight         float64    `json:"weight"`
	ValidFrom      time.Time  `json:"valid_from"`
	ValidTo        *time.Time `json:"valid_to,omitempty"`
}

// StudioFilter is applied before the result limit in both storage modes.
type StudioFilter struct {
	Query, AgentID, Kind, SourceTitle string
	Limit                             int
	History                           bool
	Window                            *harness.MemoryRange
}

// StudioMemoryRecord pairs a memory fact with its salience and source count.
type StudioMemoryRecord struct {
	harness.Memory
	Salience      int `json:"salience"`
	EvidenceCount int `json:"evidence_count,omitempty"`
}

// MarshalCoreSlotsJSON serializes structured slots into canonical compact UTF-8 JSON for core storage.
func MarshalCoreSlotsJSON(slots any) (string, error) {
	raw, err := json.Marshal(slots)
	if err != nil {
		return "", err
	}
	if len(raw) > MaxStudioCoreBytes {
		return "", api.ErrInvalid
	}
	return string(raw), nil
}
