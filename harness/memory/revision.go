package memory

import (
	"crypto/sha256"
	"encoding/hex"
)

// FactRevision fences an owner edit against a concurrent rewrite in place.
// It is a content precondition, never an authorization credential.
func FactRevision(id, fact string) string {
	sum := sha256.Sum256([]byte(id + "\x00" + fact))
	return hex.EncodeToString(sum[:])
}
