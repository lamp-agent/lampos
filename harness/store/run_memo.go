package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

// InnerCall identifies one synchronous tools.* invocation in a saved Code Mode
// tool call. Index is one-based and ModelStep identifies the saved model turn.
type InnerCall struct {
	ModelStep       int
	OuterCallID     string
	Index           int
	Name            string
	Arguments       json.RawMessage
	SideEffectClass string
	IdempotencyKey  string
}

// Output is nil until a receipt exists. A completed tool can return JSON null.
type InnerCallResult struct {
	Output  json.RawMessage
	IsError bool
}

type InnerCallStore interface {
	// fresh=true grants the first dispatch or consumes an explicit, single-use
	// approval for the exact pending mutation.
	BeginInnerCall(context.Context, Run, InnerCall) (InnerCallResult, bool, error)
	CompleteInnerCall(context.Context, Run, InnerCall, json.RawMessage, bool) error
	CheckInnerCallCount(context.Context, Run, int, string, int) error
}

const (
	maxInnerCalls = 25
	maxInnerBytes = 64 << 10 // total receipts retained per Code Mode invocation
)

func validInnerGroup(step int, outer string) bool {
	return step > 0 && step <= math.MaxInt32 && strings.TrimSpace(outer) != "" && len(outer) <= 256 &&
		utf8.ValidString(outer) && !strings.ContainsRune(outer, 0)
}

func innerDigest(s string) bool {
	if len(s) != 2*sha256.Size {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// InnerCallFingerprint binds the approval proof to the exact call and its
// recovery contract. JSON whitespace is insignificant. Invalid calls return "".
func InnerCallFingerprint(c InnerCall) string {
	return innerFingerprint(c.ModelStep, c.OuterCallID, c.Index, c.Name, c.SideEffectClass, c.IdempotencyKey, InnerArgumentsHash(c.Arguments))
}

// InnerArgumentsHash binds authorization to the original JSON values without
// retaining a second copy of sensitive script arguments in the run checkpoint.
func InnerArgumentsHash(arguments json.RawMessage) string {
	if len(arguments) > maxInnerBytes || !utf8.Valid(arguments) {
		return ""
	}
	args := canonicalArguments(arguments)
	if len(args) == 0 {
		return ""
	}
	sum := sha256.Sum256(args)
	return hex.EncodeToString(sum[:])
}

func innerFingerprint(step int, outer string, index int, name, class, key, argsHash string) string {
	if !validInnerGroup(step, outer) || index < 1 || index > maxInnerCalls || strings.TrimSpace(name) == "" || len(name) > 256 || !utf8.ValidString(name) || strings.ContainsRune(name, 0) ||
		!api.SideEffectClass(class).Valid() || !innerDigest(key) || !innerDigest(argsHash) {
		return ""
	}
	tuple, _ := json.Marshal([]any{step, outer, index, name, argsHash, class, key})
	sum := sha256.Sum256(tuple)
	return hex.EncodeToString(sum[:])
}

// InnerToolIdempotencyKey separates two scripts in the same saved model turn.
func InnerToolIdempotencyKey(run string, step int, outer string, index int) string {
	tuple, _ := json.Marshal([]any{"lamp-code-v1", run, step, outer, index})
	sum := sha256.Sum256(tuple)
	return hex.EncodeToString(sum[:])
}

func validInnerOutput(output json.RawMessage) bool {
	return len(output) <= maxInnerBytes && utf8.Valid(output) && json.Valid(output)
}

type innerMemoGroup struct {
	runID     string
	modelStep int
	outerID   string
}

type innerMemoRecord struct {
	fingerprint     string
	effectClass     string
	dispatchEpoch   uint64
	retryAuthorized bool
	result          InnerCallResult
}
