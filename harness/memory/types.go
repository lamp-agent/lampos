// Package memory defines scoped long-term memory retrieval and the fenced
// transaction executed after sleep-time model inference.
package memory

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/harness"
)

const (
	MaxCoreTokens  = 4096
	MaxWeaveEvents = 64
	MaxOperations  = 64
)

// CoreTokenCount uses the UTF-8 byte bound so a block also fits byte-fallback tokenizers.
func CoreTokenCount(s string) int { return len(s) }

type CoreBlock struct {
	Scope      string `json:"scope"`
	Content    string `json:"content"`
	Version    int    `json:"version"`
	TokenCount int    `json:"token_count"`
}

// CoreSlots is the canonical profile format for new blocks. Content preserves
// the historical representation for legacy proposals and stored profiles.
type CoreSlots struct {
	Identity           string `json:"identity,omitempty"`
	Preferences        string `json:"preferences,omitempty"`
	ActiveProjects     string `json:"active_projects,omitempty"`
	CommunicationStyle string `json:"communication_style,omitempty"`
	Constraints        string `json:"constraints,omitempty"`
}

type Query struct {
	Text                     string
	Embedding                []float32
	Reranker                 Reranker
	IncludeSupersededHistory bool
	Range                    *harness.MemoryRange
	Limit                    int
	// GraphText preserves entity phrases when Text was shortened for lexical matching.
	GraphText string
	// ProceduralLimit can supplement the main results for model projection.
	ProceduralLimit int
	// A non-nil list supplies only the already ranked lexical branch. The
	// reader reselects active, currently authorized rows and fuses vectors.
	LexicalIDs []string
	// SkipAccessTracking keeps internal maintenance reads out of recall statistics.
	SkipAccessTracking bool
}

type Reader interface {
	ReadCore(context.Context, harness.Session, bool) ([]CoreBlock, error)
	HasVectors(context.Context, harness.Session, bool, bool) (bool, error)
	HybridSearch(context.Context, harness.Session, bool, Query) ([]harness.Memory, error)
}

type Operation struct {
	Type            string     `json:"type"`
	Scope           string     `json:"scope,omitempty"`
	TargetMemoryID  string     `json:"target_memory_id,omitempty"`
	Content         string     `json:"content,omitempty"`
	Reason          string     `json:"reason,omitempty"`
	ExpectedVersion int        `json:"expected_version,omitempty"`
	CoreSlots       *CoreSlots `json:"core_slots,omitempty"`
	Embedding       []float32  `json:"-"`
	EvidenceSeq     uint64     `json:"evidence_seq,omitempty"`
	CanonicalName   string     `json:"canonical_name,omitempty"`
	Aliases         []string   `json:"aliases,omitempty"`
	EntityType      string     `json:"entity_type,omitempty"`
	Summary         string     `json:"summary,omitempty"`
	SourceEntity    string     `json:"source_entity,omitempty"`
	TargetEntity    string     `json:"target_entity,omitempty"`
	Relation        string     `json:"relation,omitempty"`
	TargetEdgeID    string     `json:"target_edge_id,omitempty"`
	SourceMemoryID  string     `json:"source_memory_id,omitempty"`
	ValidFrom       *time.Time `json:"valid_from,omitempty"`
	ValidTo         *time.Time `json:"valid_to,omitempty"`
}

type Plan struct {
	// Set by the fenced reader, never by the extraction model. Plans from
	// before a deletion must be regenerated from currently eligible evidence.
	ForgetGeneration uint64      `json:"forget_generation,omitempty"`
	Start            uint64      `json:"start"`
	End              uint64      `json:"end"`
	Ops              []Operation `json:"operations"`
	Digest           string      `json:"episodic_digest,omitempty"`
}
