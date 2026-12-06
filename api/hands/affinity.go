package hands

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

// OwnerKey avoids ambiguous separators and hides raw identities in Docker labels.
func OwnerKey(owner api.Scope) string {
	return affinityHash(owner.TenantID, owner.UserID)
}

// SandboxLockKey serializes lifecycle transitions, visits and final erasure
// in the same PostgreSQL advisory lock namespace.
func SandboxLockKey(owner api.Scope) int64 {
	sum := sha256.Sum256([]byte("lamp:computer:lifecycle:" + OwnerKey(owner)))
	return int64(binary.BigEndian.Uint64(sum[:8]))
}

func affinityHash(parts ...string) string {
	data, _ := json.Marshal(parts)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// HomeHost is shared by the client router and receiving servers. Configuration
// order never changes placement. Membership changes require volume migration.
func HomeHost(owner api.Scope, hosts []string) (string, error) {
	if err := owner.Validate(); err != nil {
		return "", err
	}
	if len(hosts) == 0 {
		return "", api.ErrInvalid
	}
	key := OwnerKey(owner)
	best, home := "", ""
	seen := make(map[string]bool, len(hosts))
	for _, host := range hosts {
		if strings.TrimSpace(host) == "" || seen[host] {
			return "", api.ErrInvalid
		}
		seen[host] = true
		score := affinityHash(key, host)
		if score > best || (score == best && host < home) {
			best, home = score, host
		}
	}
	return home, nil
}
