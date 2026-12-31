package memory

import (
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
)

// AnswerReference stays inside the private assistant receipt. The revision
// also protects against an in-place change to an existing operation ID.
type AnswerReference struct {
	ID       string `json:"id"`
	Revision string `json:"revision"`
	Via      string `json:"via"`
}

const (
	MaxAnswerReferences = 64
	RecentRunLimit      = 128
	MaxRecentUses       = 10
)

// AnswerSource verifies a canonical receipt before exposing a locator.
// The read side must separately check current ownership, policy, lineage
// and fact visibility in the same snapshot as the answer.
func AnswerSource(raw json.RawMessage, runID string, seq uint64, id, revision string) string {
	var receipt struct {
		RunID  string            `json:"lamp_feedback_run_id"`
		Origin uint64            `json:"lamp_eval_origin_seq"`
		Refs   []AnswerReference `json:"lamp_memory_uses"`
	}
	if json.Unmarshal(raw, &receipt) != nil || receipt.RunID != runID || runID == "" || receipt.Origin == 0 ||
		receipt.Origin >= seq || len(receipt.Refs) > MaxAnswerReferences {
		return ""
	}
	for _, ref := range receipt.Refs {
		if ref.ID == id && ref.Revision == revision {
			switch ref.Via {
			case api.MemoryViaAutomatic, api.MemoryViaSearch, api.MemoryViaBoth:
				return ref.Via
			}
		}
	}
	return ""
}
