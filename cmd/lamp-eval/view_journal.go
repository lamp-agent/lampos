package main

import (
	"context"
	"errors"
	"sync"

	"github.com/lamp-agent/lampos/eval"
)

// Copy each committed frame once. A reconnecting BFF can start at its own
// cursor without competing with the original stream for frames.
type viewJournal struct {
	eval.LiveView
	mu       sync.Mutex
	frames   []eval.PresentationFrame
	changed  chan struct{}
	stopped  chan struct{}
	finished bool
}

const maxViewJournalBytes = 16 << 20

func (j *viewJournal) collect(ctx context.Context, cancel context.CancelCauseFunc) {
	defer close(j.stopped)
	defer func() {
		j.mu.Lock()
		j.finished = true
		close(j.changed)
		j.mu.Unlock()
	}()
	size := 0
	for {
		select {
		case <-ctx.Done():
			return
		case f, ok := <-j.Frames:
			if !ok {
				return
			}
			size += len(f.Type) + len(f.Data) + 64
			if size > maxViewJournalBytes {
				cancel(errors.New("BFF evaluation journal exceeded 16 MiB"))
				return
			}
			j.mu.Lock()
			j.frames = append(j.frames, f)
			close(j.changed)
			j.changed = make(chan struct{})
			j.mu.Unlock()
		}
	}
}

func (j *viewJournal) next(ctx context.Context, pos int) (eval.PresentationFrame, bool) {
	for ctx.Err() == nil {
		j.mu.Lock()
		if pos < len(j.frames) {
			f := j.frames[pos]
			j.mu.Unlock()
			return f, true
		}
		wait, done := j.changed, j.finished
		j.mu.Unlock()
		if done {
			return eval.PresentationFrame{}, false
		}
		select {
		case <-ctx.Done():
			return eval.PresentationFrame{}, false
		case <-wait:
		}
	}
	return eval.PresentationFrame{}, false
}
