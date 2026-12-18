package engine

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const (
	streamBatchBytes = 4096
	streamBatchCount = 32
	streamBatchDelay = 80 * time.Millisecond
)

// One batcher owns a single model step. Keep the lock through each write so
// callbacks, the timer and the final checkpoint see the same journal order.
type streamDeltaBatcher struct {
	runs   store.RunStore
	claim  store.Run
	cancel context.CancelFunc

	mu       sync.Mutex
	sawDelta bool
	pending  []store.RunEvent
	bytes    int
	timer    *time.Timer
	err      error
}

func isStreamDelta(kind string) bool {
	return kind == "text.delta" || kind == "assistant.thinking.delta"
}

func (b *streamDeltaBatcher) emit(ctx context.Context, event store.RunEvent) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		return b.err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	delta := isStreamDelta(event.Type)
	if !delta || !b.sawDelta {
		if err := b.flushLocked(ctx); err != nil {
			return err
		}
		b.sawDelta = b.sawDelta || delta
		return b.writeLocked(ctx, []store.RunEvent{event})
	}
	b.pending = append(b.pending, event)
	b.bytes += len(event.Data)
	if b.bytes >= streamBatchBytes || len(b.pending) >= streamBatchCount {
		return b.flushLocked(ctx)
	}
	if b.timer == nil {
		// Measure from the oldest pending delta. A stopped timer already
		// waiting on mu must not flush a newer batch.
		var timer *time.Timer
		timer = time.AfterFunc(streamBatchDelay, func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			if b.timer == timer {
				b.flushLocked(ctx)
			}
		})
		b.timer = timer
	}
	return nil
}

func (b *streamDeltaBatcher) flush(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.flushLocked(ctx)
}

func (b *streamDeltaBatcher) flushLocked(ctx context.Context) error {
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
	if len(b.pending) == 0 {
		return b.err
	}
	err := b.writeLocked(ctx, b.pending)
	clear(b.pending)
	b.pending, b.bytes = b.pending[:0], 0
	return err
}

func (b *streamDeltaBatcher) writeLocked(ctx context.Context, events []store.RunEvent) error {
	// A timer may be the only writer while the provider is idle.
	err := func() (err error) {
		defer fault.Recover(ctx, faultTraceID(ctx), telemetry.ReportPanic, &err)
		return b.runs.AppendRunEvents(ctx, b.claim, events)
	}()
	if err != nil {
		b.err = fmt.Errorf("%w: %w", errCheckpointIO, err)
		b.cancel()
	}
	return b.err
}
