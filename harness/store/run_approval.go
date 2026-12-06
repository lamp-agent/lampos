package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math/big"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

const UncertainSideEffect = "uncertain_side_effect_recovery"

// ToolDispatchIntent records the tool and exact request before any external dispatch.
type ToolDispatchIntent struct {
	EdgeApprovalID   string              `json:"edge_approval_id,omitempty"`
	MediaStartedUnix int64               `json:"media_started_unix,omitempty"`
	MediaRoute       string              `json:"media_route,omitempty"`
	Class            api.SideEffectClass `json:"class"`
	Key              string              `json:"idempotency_key"`
	RequestHash      string              `json:"request_hash"`
	BundleDigest     string              `json:"bundle_digest,omitempty"`
	Route            string              `json:"route"`
}

func ToolCallFingerprint(name, arguments string) string {
	raw, _ := json.Marshal([2]string{name, arguments})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// SameToolArguments compares a checkpointed request with the JSON object shown
// to the approver, including when PostgreSQL has normalized its representation.
func SameToolArguments(a, b json.RawMessage) bool {
	x := canonicalArguments(a)
	return len(x) != 0 && bytes.Equal(x, canonicalArguments(b))
}

// Reservations and interaction arguments travel through PostgreSQL jsonb,
// which normalizes object order and decimal spelling. Preserve every decimal
// digit, including integers outside float64, when comparing their contents.
func canonicalArguments(raw []byte) []byte {
	if !json.Valid(raw) {
		return nil
	}
	var value map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil || value == nil {
		return nil
	}
	out, _ := json.Marshal(normalizeJSONNumbers(value))
	return out
}

func normalizeJSONNumbers(value any) any {
	switch n := value.(type) {
	case map[string]any:
		for k, v := range n {
			n[k] = normalizeJSONNumbers(v)
		}
	case []any:
		for i, v := range n {
			n[i] = normalizeJSONNumbers(v)
		}
	case json.Number:
		raw := string(n)
		negative := strings.HasPrefix(raw, "-")
		raw = strings.TrimPrefix(raw, "-")
		var power big.Int
		if i := strings.IndexAny(raw, "eE"); i >= 0 {
			power.SetString(raw[i+1:], 10)
			raw = raw[:i]
		}
		integer, fraction, _ := strings.Cut(raw, ".")
		digits := strings.TrimLeft(integer+fraction, "0")
		if digits == "" {
			return json.Number("0")
		}
		mantissa := strings.TrimRight(digits, "0")
		power.Add(&power, big.NewInt(int64(len(digits)-len(mantissa)-len(fraction))))
		if negative {
			mantissa = "-" + mantissa
		}
		if power.Sign() == 0 {
			return json.Number(mantissa)
		}
		return json.Number(mantissa + "e" + power.String())
	}
	return value
}

// A crash retry grants a new attempt only on the dispatch the user saw.
// A persisted runtime checkpoint binds the outer request, optional inner
// journal intent and any previously approved changes to the presented action.
func (c interactionCheckpoint) matchesRecoveryIntent(r Run) bool {
	p := c.Interaction
	if p == nil || r.Status != RunWaitingApproval || r.LastError != UncertainSideEffect || p.Kind != InteractionHITL || p.RiskReason != UncertainSideEffect || r.CheckpointStep < 1 || c.Phase != "TOOL_DISPATCHING" || c.JobID != "" || c.IntentEpoch == 0 || c.IntentEpoch > r.LeaseEpoch || c.ModelStep < 1 || c.NextCall < 0 || c.NextCall >= len(c.Calls) {
		return false
	}
	call := c.Calls[c.NextCall]
	i := c.Dispatch
	if i == nil || i.Class != api.ExternalMutation || call.ID == "" || call.Name == "" || i.Key != api.ToolIdempotencyKey(r.ID, c.ModelStep, call.ID) || i.RequestHash != ToolCallFingerprint(call.Name, call.Arguments) {
		return false
	}
	shown := canonicalArguments(p.ProposedArgs)
	if len(shown) == 0 {
		return false
	}
	if c.InnerIndex == nil {
		if i.Route != "direct" || call.Name == "run_tool_script" || c.InnerHash != "" || c.InnerArgsHash != "" || p.CallID != call.ID || p.ToolName != call.Name {
			return false
		}
		args := call.Arguments
		if c.EffectiveArgs != "" {
			args = c.EffectiveArgs
		}
		return bytes.Equal(shown, canonicalArguments([]byte(args)))
	}
	index := *c.InnerIndex
	if i.Route != "journaled_code" || call.Name != "run_tool_script" || c.InnerEffectClass != api.ExternalMutation || !innerDigest(c.InnerHash) || !innerDigest(c.InnerArgsHash) || p.CallID != InnerToolIdempotencyKey(r.ID, c.ModelStep, call.ID, index) {
		return false
	}
	bound := innerFingerprint(c.ModelStep, call.ID, index, p.ToolName, string(c.InnerEffectClass), p.CallID, c.InnerArgsHash)
	if bound != c.InnerHash {
		return false
	}
	if index == c.EffectiveInnerIndex && c.EffectiveInnerArgs != "" {
		return bytes.Equal(shown, canonicalArguments([]byte(c.EffectiveInnerArgs)))
	}
	return InnerArgumentsHash(shown) == c.InnerArgsHash
}
