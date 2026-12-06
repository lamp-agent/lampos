// Package ownerkeys defines the storage key contract shared by data writers and
// the erasure worker. Its inputs must come from an authenticated, validated scope.
package ownerkeys

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
)

func hash(parts ...string) string {
	raw, _ := json.Marshal(parts)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// Digest is a fixed-width path and glob safe encoding of the complete owner.
func Digest(o api.Scope) string { return hash(o.TenantID, o.UserID) }

// DrillCacheNamespace is safe to use in glob scans: valid IDs contain no metacharacters.
func DrillCacheNamespace(drillID string) string {
	if !traffic.ValidSyntheticID(drillID) {
		return ""
	}
	return "lamp:drill:" + drillID + ":"
}

func drillID(o api.Scope) string {
	c, err := traffic.ForOwner(o.TenantID, o.UserID)
	if err != nil {
		// Even a malformed reserved binding cannot address a live key. Admission
		// rejects it before use; the digest keeps defensive cleanup owner-scoped.
		return "drill_invalid-" + Digest(o)[:16]
	}
	return c.DrillID
}

func objectPrefix(o api.Scope, kind string) string {
	if d := drillID(o); d != "" {
		return "quarantine-drill/" + d + "/" + kind + "/" + Digest(o) + "/"
	}
	return kind + "/" + Digest(o) + "/"
}
func Artifacts(o api.Scope) string { return objectPrefix(o, "artifacts") }
func Media(o api.Scope) string     { return objectPrefix(o, "media") }
func Sandboxes(o api.Scope) string { return objectPrefix(o, "sandboxes") }

const namespace = "lamp:owner:{"

// CachePrefix keeps all owner-local entries discoverable after a rewind,
// policy change or loss of the corresponding SQL metadata. The hash tag
// places the owner's data and control keys in the same slot.
func CachePrefix(o api.Scope) string {
	if d := drillID(o); d != "" {
		return DrillCacheNamespace(d) + "owner:{" + Digest(o) + "}:"
	}
	return namespace + Digest(o) + "}:"
}

func ErasureFence(o api.Scope) string {
	if d := drillID(o); d != "" {
		return DrillCacheNamespace(d) + "erased:{" + Digest(o) + "}"
	}
	return "lamp:erased:{" + Digest(o) + "}"
}

// FenceForKey binds an opaque cache key to the owner's control key in the
// same Valkey slot. Invalid or non-owner keys have no matching fence.
func FenceForKey(key string) string {
	base := "lamp:"
	if rest, shadow := strings.CutPrefix(key, "lamp:drill:"); shadow {
		id, _, ok := strings.Cut(rest, ":")
		if !ok || !traffic.ValidSyntheticID(id) {
			return ""
		}
		base = DrillCacheNamespace(id)
	}
	s, ok := strings.CutPrefix(key, base+"owner:{")
	digest, suffix, found := strings.Cut(s, "}:")
	if !ok || !found || suffix == "" || len(digest) != sha256.Size*2 {
		return ""
	}
	for _, b := range digest {
		if !(b >= '0' && b <= '9' || b >= 'a' && b <= 'f') {
			return ""
		}
	}
	return base + "erased:{" + digest + "}"
}

// RequestFence returns the erasure fence only when a bound request owns the
// opaque key. Background publishers without a request use their persisted key.
func RequestFence(ctx context.Context, key string) (string, error) {
	fence := FenceForKey(key)
	if fence == "" {
		return "", api.ErrInvalid
	}
	if c, ok := traffic.FromContext(ctx); ok {
		owner := api.Scope{TenantID: c.TenantID, UserID: c.UserID}
		if fence != ErasureFence(owner) {
			return "", api.ErrForbidden
		}
	}
	return fence, nil
}

// CallRoom stores the primary session and active transport state under the
// owner. A separate anonymous reservation prevents duplicate room IDs.
func CallRoom(o api.Scope, id string) string { return CachePrefix(o) + "call:" + hash(id) }
func CallReservation(id string) string       { return "lamp:room-reserved:" + hash(id) }

func Window(o api.Scope, session string) string {
	return CachePrefix(o) + "window:v3:" + hash(session)
}

func Heartbeat(o api.Scope, session, run string, epoch uint64) string {
	return CachePrefix(o) + "heartbeat:" + hash(session, run, strconv.FormatUint(epoch, 10))
}

func Prewarm(o api.Scope) string { return CachePrefix(o) + "prewarm" }

func MemoryRecall(o api.Scope, digest string) string {
	return CachePrefix(o) + "memory-recall:v1:" + digest
}

func WebSearch(o api.Scope, digest string) string {
	return CachePrefix(o) + "web-search:" + digest
}
