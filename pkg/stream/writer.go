package stream

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"
)

// Writer decouples push-based turn callbacks from a single socket. The
// publisher hands off immutable, freshly encoded frames. Close joins the
// writer before the HTTP handler returns.
type Writer struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	mu     sync.Mutex
	queue  ring
	closed bool
	wake   chan struct{}
	done   chan struct{}
}

func NewHTTPWriter(ctx context.Context, w http.ResponseWriter, queueBytes int) *Writer {
	ctrl := http.NewResponseController(w)
	return newWriter(ctx, queueBytes, func(ctx context.Context, data []byte) error {
		deadline := time.Now().Add(5 * time.Second)
		if bound, ok := ctx.Deadline(); ok && bound.Before(deadline) {
			deadline = bound
		}
		if err := ctrl.SetWriteDeadline(deadline); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return err
		}
		if err := writeFrame(w, data); err != nil {
			return err
		}
		if err := ctrl.Flush(); err != nil {
			return err
		}
		_ = ctrl.SetWriteDeadline(time.Time{})
		return nil
	})
}

func newWriter(parent context.Context, queueBytes int, write func(context.Context, []byte) error) *Writer {
	ctx, cancel := context.WithCancelCause(parent)
	w := &Writer{queue: ring{budget: queueBytes}, ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1), done: make(chan struct{})}
	go w.run(write)
	return w
}

func (w *Writer) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// Offer takes ownership of data and never waits for the network.
func (w *Writer) Offer(data []byte, delta bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := context.Cause(w.ctx); err != nil {
		return err
	}
	if w.closed {
		return context.Canceled
	}
	if !w.queue.push(data, delta) {
		w.cancel(ErrSlowConsumer)
		return ErrSlowConsumer
	}
	w.signal()
	return nil
}

func (w *Writer) run(write func(context.Context, []byte) error) {
	defer close(w.done)
	for w.ctx.Err() == nil {
		w.mu.Lock()
		if w.queue.count == 0 {
			closed := w.closed
			w.mu.Unlock()
			if closed {
				return
			}
			select {
			case <-w.ctx.Done():
				return
			case <-w.wake:
			}
			continue
		}
		data := w.queue.pop()
		w.mu.Unlock()
		if err := write(w.ctx, data); err != nil {
			w.cancel(err)
			return
		}
	}
}

func (w *Writer) Close() {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
	w.signal()
	<-w.done
	w.cancel(nil)
}
