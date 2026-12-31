package model

import (
	"context"
	"fmt"
	"time"

	"github.com/lamp-agent/lampos/pkg/boundary"
)

var ErrFirstTokenTimeout = fmt.Errorf("model first token timeout: %w", context.DeadlineExceeded)

// FirstTokenStream cancels transport I/O, including header reads. Only generated
// content disarms the timer. Role-only frames and SSE comments are keepalives.
// The adapter must serialize callbacks and stop delivering before returning.
func (e Endpoint) FirstTokenStream(ctx context.Context, emit func(ChatDelta) error, stream func(context.Context, func(ChatDelta) error) error) error {
	limit := e.FirstTokenTimeout
	if limit == 0 {
		limit = min(15*time.Second, e.Timeout)
	}
	child, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	timer := time.AfterFunc(limit, func() { cancel(ErrFirstTokenTimeout) })
	defer timer.Stop()
	waiting := true
	var output streamOutput
	err := stream(child, func(d ChatDelta) error {
		if waiting && d.HasToken() {
			if !timer.Stop() {
				// The callback may have started but not yet published cancellation.
				cancel(ErrFirstTokenTimeout)
			}
			waiting = false
		}
		if err := child.Err(); err != nil {
			return err
		}
		if err := output.inspect(d); err != nil {
			// Preserve the last cumulative usage receipt even if the same
			// frame contains text that cannot be released.
			if d.Usage != nil {
				if receiptErr := emit(ChatDelta{Usage: d.Usage}); receiptErr != nil {
					cancel(receiptErr)
					return receiptErr
				}
			}
			cancel(err)
			return err
		}
		return emit(d)
	})
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if cause := context.Cause(child); cause != nil {
		return cause
	}
	return err
}

type streamOutput struct {
	text, summary boundary.DegenerationBreaker
	arguments     map[int]*boundary.ToolArgumentStream
}

func (s *streamOutput) inspect(d ChatDelta) error {
	if err := s.text.Feed(d.Text); err != nil {
		return err
	}
	if err := s.summary.Feed(d.PublicSummary); err != nil {
		return err
	}
	for _, part := range d.Tools {
		if part.Index < 0 || part.Index >= 128 {
			return fmt.Errorf("invalid streamed tool index")
		}
		if part.Arguments == "" {
			continue
		}
		if s.arguments == nil {
			s.arguments = make(map[int]*boundary.ToolArgumentStream)
		}
		b := s.arguments[part.Index]
		if b == nil {
			b = new(boundary.ToolArgumentStream)
			s.arguments[part.Index] = b
		}
		if err := b.Feed(part.Arguments); err != nil {
			return err
		}
	}
	// Plugins may emit an entire call only when the choice completes.
	for _, complete := range d.ToolCalls {
		var b boundary.ToolArgumentStream
		if err := b.Feed(complete.Arguments); err != nil {
			return err
		}
	}
	return nil
}

// HasToken excludes heartbeats, role announcements and usage-only frames.
func (d ChatDelta) HasToken() bool {
	return d.tokenBytes() > 0 || len(d.ToolCalls) > 0 || len(d.ReadyTools) > 0
}

func (d ChatDelta) tokenBytes() int {
	n := len(d.Text) + len(d.PublicSummary)
	for _, tool := range d.Tools {
		n += len(tool.Name) + len(tool.Arguments)
	}
	return n
}
