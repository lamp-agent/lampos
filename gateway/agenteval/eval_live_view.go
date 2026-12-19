package agenteval

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/harness/store"
)

// Tail the trial's committed journal while its worker is still running. The
// final read happens before the episode closes its isolated database. A slow
// or disconnected presentation consumer is bounded by the trial context.
func (e *EvalTrial[P]) OpenCommittedView(ctx context.Context, run store.Run) func() error {
	repo := e.Repository.(store.RunStore)
	project := e.Options.Profiles.EvalHost().Frame
	owner := e.Owner
	viewer := api.SessionViewer{TenantID: owner.TenantID, UserID: owner.UserID}
	if e.ViewPrincipal != nil {
		viewer = *e.ViewPrincipal
	}
	frames := make(chan eval.PresentationFrame, 64)
	e.Request.OpenView(eval.LiveView{RunID: run.ID, SessionID: run.SessionID, Viewer: viewer, Frames: frames})
	flush := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		defer close(frames)
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		var cursor uint64
		read := func() error {
			const pageSize = 128
			for {
				events, err := repo.ListRunEvents(ctx, owner, run.SessionID, cursor, pageSize)
				if err != nil {
					return err
				}
				for _, event := range events {
					cursor = event.Seq
					if event.RunID != run.ID {
						continue
					}
					kind, data := project(event)
					select {
					case frames <- eval.PresentationFrame{Type: kind, Data: data}:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				if len(events) < pageSize {
					return nil
				}
			}
		}
		for {
			if err := read(); err != nil {
				result <- err
				return
			}
			select {
			case <-ctx.Done():
				result <- ctx.Err()
				return
			case <-flush:
				result <- read()
				return
			case <-ticker.C:
			}
		}
	}()
	return func() error {
		close(flush)
		return <-result
	}
}
