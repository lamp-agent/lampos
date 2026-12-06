package node

import (
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/drivers"
)

func (a *Agent) PurgeArchive(ctx context.Context, owner api.Scope, epoch uint64) error {
	if owner.Validate() != nil {
		return api.ErrInvalid
	}
	spec := drivers.Spec{SandboxID: wire.OwnerKey(owner), ArchiveEpoch: epoch}
	return a.cfg.Archive.Purge(ctx, owner, spec.ArchiveID())
}

// All nodes in the fleet use the same snapshot bucket. Retrying through a
// healthy peer addresses exactly the same retired namespace.
func (r *Remote) PurgeArchive(ctx context.Context, owner api.Scope, epoch uint64) error {
	if owner.Validate() != nil {
		return api.ErrInvalid
	}
	var last error
	for _, id := range slices.Sorted(maps.Keys(r.endpoints)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		last = r.call(ctx, id, "purge-archive", request{NodeID: id, ArchiveOwner: &owner, ArchiveEpoch: epoch}, nil)
		if last == nil {
			return nil
		}
	}
	return errors.Join(errors.New("snapshot purge unavailable"), last)
}
