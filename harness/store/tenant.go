package store

import "crypto/sha256"

func tenantDigest(external string) []byte {
	digest := sha256.Sum256([]byte(external))
	return digest[:]
}
