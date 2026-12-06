package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
)

// MaxContentBytes is the per-field capture limit. Discard an oversized field
// in full so a partial credential can never slip past redaction.
const MaxContentBytes = 4096

type modelContextKey struct{}

// WithModelContext carries only the immutable projection metadata for this
// model call. The epoch is the pinned summary event sequence, zero if absent.
func WithModelContext(ctx context.Context, digests []string, epoch uint64) context.Context {
	return context.WithValue(ctx, modelContextKey{}, []attribute.KeyValue{
		attribute.StringSlice("lamp.context.loaded_skill_digests", digests),
		attribute.Int64("lamp.context.compaction_epoch", int64(epoch)),
	})
}
