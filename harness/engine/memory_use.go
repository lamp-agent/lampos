package engine

import (
	"context"
	"crypto/sha256"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// This ledger exists only during preparation of one durable personal model
// step. Only trusted projection sites mint tags. A provider, external tool
// or user can copy the rendered text but cannot supply its tag.
type memoryProjectionKey struct{}
type scriptMemoryOriginKey struct{}

func privateMemoryResult() json.RawMessage { return json.RawMessage(memory.PrivateResult) }

// An inner result can come from a durable replay. Never stamp a fresh
// generation on an old read, even if the script also makes a fresh search.
func oldestMemoryRevision(current *uint64, raw json.RawMessage) *uint64 {
	var rows []struct {
		Revision *uint64 `json:"memory_revision"`
	}
	if json.Unmarshal(raw, &rows) == nil && len(rows) > 0 && rows[0].Revision != nil && (current == nil || *rows[0].Revision < *current) {
		return rows[0].Revision
	}
	return current
}

func (h *DynamicHarness) refreshScriptMemory(ctx context.Context, s harness.Session, events []harness.SessionEvent) []harness.SessionEvent {
	origin, _ := ctx.Value(scriptMemoryOriginKey{}).(uint64)
	var checked, allowed, versioned bool
	var generation uint64
	return store.MaskMemoryScripts(events, func(e harness.SessionEvent, source store.ScriptMemory) bool {
		if origin == 0 || e.Seq <= origin || e.SourceSessionID != "" {
			return false
		}
		if !checked {
			checked = true
			ok, err := h.personalMemoryAllowed(ctx, s)
			memoryStore := h.sessionMemory(s)
			allowed = ok && err == nil && memoryStore != nil
			if reader, available := memoryStore.(store.MemoryGenerationReader); allowed && available {
				generation, err = reader.MemoryGeneration(ctx, s)
				versioned = err == nil
				allowed = versioned
			}
		}
		return allowed && (source.Revision == nil || versioned && *source.Revision == generation)
	})
}

type memoryLedger struct {
	origin  uint64
	entries []memoryEntry
}
type memoryEntry struct {
	role   api.Role
	call   string
	digest [32]byte
	refs   []memory.AnswerReference
}

func memoryRef(id, kind, fact, via string) memory.AnswerReference {
	// Unlinked graph edges have their own IDs, outside the fact bank.
	if id == "" || fact == "" || kind == harness.MemoryGraph {
		return memory.AnswerReference{}
	}
	return memory.AnswerReference{ID: id, Revision: memory.FactRevision(id, fact), Via: via}
}

func trackMemory(ctx context.Context, msg *providers.Message, refs []memory.AnswerReference) {
	ledger, _ := ctx.Value(memoryProjectionKey{}).(*memoryLedger)
	if ledger == nil || len(refs) == 0 || len(msg.Parts) != 1 || msg.UntrustedSource != "" || msg.ProjectionTag != 0 {
		return
	}
	ledger.entries = append(ledger.entries, memoryEntry{msg.Role, msg.ToolCallID, sha256.Sum256([]byte(msg.Parts[0].Text)), refs})
	msg.ProjectionTag = uint32(len(ledger.entries))
}

// Read only successful built-in receipts from this turn's local history.
// VerifiedTool comes from dispatch, independent of the assistant proposal
// and tool body. An oversized, clipped first row is not a complete fact.
func trackMemoryTool(ctx context.Context, e harness.SessionEvent, payload eventPayload, msg *providers.Message) {
	ledger, _ := ctx.Value(memoryProjectionKey{}).(*memoryLedger)
	if ledger == nil || e.Seq <= ledger.origin || e.SourceSessionID != "" || e.Role != api.Tool || msg.Role != api.Tool ||
		payload.BatchID == "" || msg.ToolCallID == "" || msg.UntrustedSource != "" || len(msg.Parts) != 1 ||
		(payload.Activity.VerifiedTool != "search_memory" && payload.Activity.VerifiedTool != "memory_search") {
		return
	}
	var rows []memoryMatch
	if json.Unmarshal([]byte(msg.Parts[0].Text), &rows) != nil || len(rows) == 0 || rows[0].Revision == nil {
		return
	}
	var refs []memory.AnswerReference
	for _, row := range rows {
		if !row.Truncated {
			refs = append(refs, memoryRef(row.ID, row.Kind, row.Fact, api.MemoryViaSearch))
		}
	}
	trackMemory(ctx, msg, refs)
}

// Consume only intact parts in the exact request after final budgeting,
// expiry checks, compaction and masking. Nothing is persisted here. Only a
// successful final answer can commit the references alongside its event.
func (l *memoryLedger) release(messages []providers.Message) []memory.AnswerReference {
	if l == nil {
		return nil
	}
	var out []memory.AnswerReference
	index := make(map[string]int)
	for i := range messages {
		msg := &messages[i]
		tag := msg.ProjectionTag
		msg.ProjectionTag = 0
		if tag == 0 || tag > uint32(len(l.entries)) {
			continue
		}
		entry := l.entries[tag-1]
		if msg.Role != entry.role || msg.ToolCallID != entry.call || msg.UntrustedSource != "" || len(msg.Parts) != 1 ||
			entry.digest != sha256.Sum256([]byte(msg.Parts[0].Text)) {
			continue
		}
		for _, ref := range entry.refs {
			if ref.ID == "" {
				continue
			}
			if j, exists := index[ref.Revision]; exists {
				if out[j].Via != ref.Via {
					out[j].Via = api.MemoryViaBoth
				}
			} else if len(out) < memory.MaxAnswerReferences {
				index[ref.Revision] = len(out)
				out = append(out, ref)
			}
		}
	}
	return out
}
