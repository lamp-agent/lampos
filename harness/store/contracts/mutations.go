package contracts

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/lamp-agent/lampos/api"
)

// MutationStore fences speculative results only. An ineligible generation
// must never prevent a normal, authorized read. Always recheck the generation
// after joining a speculative computation, before publishing its result.
type MutationStore interface {
	MutationGeneration(context.Context, api.Scope, string) (generation uint64, usable bool, err error)
	BeginMutation(context.Context, api.Scope, string) (finish func(context.Context) error, err error)
	BeginJobMutation(ctx context.Context, owner api.Scope, sessionID, operationKey string) error
	// BeginBoundedMutation is only for writers whose authority is guaranteed
	// to end at expiry. A remote job without such a bound must use BeginJobMutation.
	BeginBoundedMutation(ctx context.Context, owner api.Scope, sessionID, operationKey string, expiry time.Time) error
	FinishJobMutation(ctx context.Context, owner api.Scope, sessionID, operationKey string) error
}

func JobMutationHash(sid, key string) ([32]byte, error) {
	if !ValidID(sid) || key == "" || len(key) > 512 {
		return [32]byte{}, api.ErrInvalid
	}
	return sha256.Sum256([]byte(sid + ":" + key)), nil
}
