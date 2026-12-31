package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

// A session has exactly one writer. Interruptions go ahead of queued media.
// At most the frame currently on the socket can precede an audio clear.
type callWriter struct {
	mu          sync.Mutex
	queue       []providers.RealtimeEvent
	head, count int
	bytes       int
	closed      bool
	wake        chan struct{}

	// Only the LiveKit peer opts in. Aborting a partially written WebSocket
	// message would close that connection.
	interruptible bool
	playing       string
	cut           context.CancelCauseFunc
}

var errPlaybackCleared = errors.New("playback cleared")

func newCallWriter() *callWriter { return &callWriter{wake: make(chan struct{}, 1)} }

func (w *callWriter) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *callWriter) at(index int) *providers.RealtimeEvent {
	return &w.queue[(w.head+index)%len(w.queue)]
}

func (w *callWriter) grow() {
	n := min(256, max(8, 2*len(w.queue)))
	queue := make([]providers.RealtimeEvent, n)
	for i := 0; i < w.count; i++ {
		queue[i] = *w.at(i)
	}
	w.queue, w.head = queue, 0
}

func mediaBytes(e providers.RealtimeEvent) int {
	return len(e.Data) + len(e.Text) + len(e.VerbatimSpeech)
}

// Preserve numbered and time-aligned segments. Only adjacent fragments of
// the same unnumbered transcript may share a WebSocket message.
func mergeTranscript(a, b providers.RealtimeEvent) bool {
	return a.Kind == providers.TranscriptDelta && b.Kind == providers.TranscriptDelta &&
		a.TurnID == b.TurnID && a.Role == b.Role && a.ResponseID == b.ResponseID &&
		a.ContentIndex == b.ContentIndex && a.Sequence == 0 && b.Sequence == 0 &&
		a.Offset == b.Offset && !b.SentenceStart && b.TTFA == nil &&
		len(a.Data)+len(b.Data) == 0 && len(a.Text)+len(b.Text) <= 8<<10
}

func (w *callWriter) push(e providers.RealtimeEvent) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return context.Canceled
	}
	priority := e.Kind == providers.AudioClear || e.Kind == providers.Interrupt
	if e.Kind == providers.AudioClear {
		// Clear only after the coordinator has checked the turn and offset.
		// Registering the current write under the queue lock leaves no gap
		// between removing a queued chunk and making it interruptible.
		if w.cut != nil && w.playing == e.TurnID {
			w.cut(errPlaybackCleared)
		}
		kept := 0
		for i := 0; i < w.count; i++ {
			v := *w.at(i)
			if v.TurnID == e.TurnID && (v.Kind == providers.AudioChunk || v.Kind == providers.AudioDone || v.Kind == providers.TranscriptDelta) {
				w.bytes -= mediaBytes(v)
				continue
			}
			*w.at(kept) = v
			kept++
		}
		for i := kept; i < w.count; i++ {
			*w.at(i) = providers.RealtimeEvent{}
		}
		w.count = kept
	}
	if w.bytes+mediaBytes(e) > 16<<20 {
		return fmt.Errorf("%w: call peer exceeded media buffer", api.ErrInvalid)
	}
	if w.count != 0 && mergeTranscript(*w.at(w.count - 1), e) {
		w.at(w.count - 1).Text += e.Text
		w.bytes += len(e.Text)
		return nil
	}
	if w.count == 256 {
		return fmt.Errorf("%w: call peer exceeded media buffer", api.ErrInvalid)
	}
	if w.count == len(w.queue) {
		w.grow()
	}
	w.bytes += mediaBytes(e)
	index := w.count
	if priority {
		index = 0
		for index < w.count && (w.at(index).Kind == providers.AudioClear || w.at(index).Kind == providers.Interrupt) {
			index++
		}
		for j := w.count; j > index; j-- {
			*w.at(j) = *w.at(j - 1)
		}
	}
	*w.at(index) = e
	w.count++
	w.signal()
	return nil
}

func (w *callWriter) finish() {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
	w.signal()
}

func (w *callWriter) run(ctx context.Context, send func(context.Context, providers.RealtimeEvent) error) error {
	for ctx.Err() == nil {
		w.mu.Lock()
		if w.count == 0 {
			closed := w.closed
			w.mu.Unlock()
			if closed {
				return nil
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-w.wake:
			}
			continue
		}
		e := *w.at(0)
		*w.at(0) = providers.RealtimeEvent{}
		w.head = (w.head + 1) % len(w.queue)
		w.count--
		w.bytes -= mediaBytes(e)
		writeCtx := ctx
		paced := w.interruptible && (e.Kind == providers.AudioChunk || e.Kind == providers.AudioDone)
		if paced {
			w.playing = e.TurnID
			writeCtx, w.cut = context.WithCancelCause(ctx)
		}
		w.mu.Unlock()
		err := send(writeCtx, e)
		if paced {
			w.mu.Lock()
			w.cut(nil)
			w.cut, w.playing = nil, ""
			w.mu.Unlock()
			if errors.Is(err, context.Canceled) && context.Cause(writeCtx) == errPlaybackCleared {
				continue
			}
		}
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}
