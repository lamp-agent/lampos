package engine

import (
	"context"
	"slices"

	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// Attribute a call to the same visible mounts and pinned summary that were
// used to assemble its context, even if a newer summary has since appeared.
func modelContext(ctx context.Context, state *viewState, p HarnessProfile, w harness.Window) context.Context {
	if !telemetry.Enabled() {
		return ctx
	}
	var epoch uint64
	if w.Summary != nil {
		epoch = w.Summary.Seq
	}
	var digests []string
	for _, lease := range visibleLeases(state, p) {
		if digest := lease.Mount.BundleDigest; skillbundle.ValidDigest(digest) {
			digests = append(digests, digest)
		}
	}
	slices.Sort(digests)
	return telemetry.WithModelContext(ctx, slices.Compact(digests), epoch)
}
