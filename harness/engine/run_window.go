package engine

import (
	"context"
	"fmt"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// recallWindow is the shared history hydration boundary across direct, durable and live turns.
func (h *DynamicHarness) recallWindow(ctx context.Context, owner api.Scope, sessionID, agentID string) (harness.Window, error) {
	defer telemetry.TimeStage(ctx, agentID, telemetry.StageContext)()
	return h.cfg.Store.Recall(ctx, owner, sessionID)
}

func (s *runStep) executionWindow(ctx context.Context) (harness.Window, error) {
	if s.analysisPulse() {
		// The authenticated session head is sufficient for commitAtHead's CAS.
		// Never hydrate a private chat or resume a previously pinned projection.
		s.c.SummarySeq, s.c.WindowSeqs = 0, nil
		return harness.Window{Head: s.session.LastSeq, LineageRevision: s.session.LineageRevision}, nil
	}
	w, err := s.h.recallWindow(ctx, s.run.Owner, s.run.SessionID, s.session.AgentID)
	if err != nil {
		return harness.Window{}, err
	}
	if w.Head != s.session.LastSeq || w.LineageRevision != s.session.LineageRevision {
		return harness.Window{}, api.ErrConflict
	}
	return s.window(ctx, w)
}

// A run pins canonical sequence numbers, never signed media URLs or a model
// prompt. A concurrent call may append or compact the session while the run is
// waiting on Hands. Rebuild only the original view plus this run's own events.
func (s *runStep) window(ctx context.Context, w harness.Window) (harness.Window, error) {
	if !s.c.started() {
		if s.run.OriginEventSeq != 0 {
			var err error
			w, err = s.triggerWindow(ctx, w)
			if err != nil {
				return harness.Window{}, err
			}
		}
		if w.Summary != nil {
			s.c.SummarySeq = w.Summary.Seq
		}
		s.c.WindowSeqs = make([]uint64, 0, len(w.Events)+1)
		for _, e := range w.Events {
			s.c.WindowSeqs = append(s.c.WindowSeqs, e.Seq)
		}
		return w, nil
	}
	if len(s.c.WindowSeqs) == 0 && !s.c.PulseStarted {
		return harness.Window{}, errInvalidCheckpoint
	}
	known := make(map[uint64]harness.SessionEvent, len(w.Events)+1)
	for _, e := range w.Events {
		known[e.Seq] = e
	}
	if w.Summary != nil {
		known[w.Summary.Seq] = *w.Summary
	}
	history, _ := s.h.cfg.Store.(interface {
		History(context.Context, api.Scope, string, uint64, int) ([]harness.SessionEvent, error)
	})
	load := func(seq uint64) (harness.SessionEvent, error) {
		if e, ok := known[seq]; ok {
			return e, nil
		}
		if history == nil || seq == 0 {
			return harness.SessionEvent{}, fmt.Errorf("%w: missing run history", api.ErrConflict)
		}
		rows, err := history.History(ctx, s.run.Owner, s.session.ID, seq-1, 200)
		if err != nil {
			return harness.SessionEvent{}, err
		}
		if len(rows) == 0 || rows[0].Seq != seq {
			return harness.SessionEvent{}, fmt.Errorf("%w: run event no longer available", api.ErrConflict)
		}
		for _, e := range rows {
			if e.Owner != s.run.Owner || e.SessionID != s.session.ID {
				return harness.SessionEvent{}, api.ErrForbidden
			}
			known[e.Seq] = e
		}
		return rows[0], nil
	}
	result := harness.Window{Head: w.Head, LineageRevision: w.LineageRevision, Events: make([]harness.SessionEvent, 0, len(s.c.WindowSeqs))}
	if s.c.SummarySeq != 0 {
		e, err := load(s.c.SummarySeq)
		if err != nil {
			return result, err
		}
		result.Summary = &e
	}
	for _, seq := range s.c.WindowSeqs {
		e, err := load(seq)
		if err != nil {
			return result, err
		}
		result.Events = append(result.Events, e)
	}
	return result, nil
}

// An external trigger is visible in the room before its work is claimed. Pin
// the prefix seen by the speaker, even if another message or a compaction
// committed while the run was queued. Head stays current for fenced writes.
func (s *runStep) triggerWindow(ctx context.Context, current harness.Window) (harness.Window, error) {
	origin := s.run.OriginEventSeq
	result := harness.Window{Head: current.Head, LineageRevision: current.LineageRevision}
	if origin > current.Head || s.run.TriggerExternalMessageID == "" {
		return result, errInvalidCheckpoint
	}
	if current.Summary == nil || current.Summary.Seq < origin {
		result.Summary = current.Summary
		for _, e := range current.Events {
			if e.Seq > origin {
				break
			}
			result.Events = append(result.Events, e)
		}
	} else {
		history, ok := s.h.cfg.Store.(interface {
			History(context.Context, api.Scope, string, uint64, int) ([]harness.SessionEvent, error)
		})
		if !ok {
			return result, errInvalidCheckpoint
		}
		for cursor := uint64(0); cursor < origin; {
			rows, err := history.History(ctx, s.run.Owner, s.run.SessionID, cursor, int(min(origin-cursor, 200)))
			if err != nil {
				return result, err
			}
			if len(rows) == 0 {
				return result, errInvalidCheckpoint
			}
			for _, e := range rows {
				if e.Seq != cursor+1 || e.Seq > origin || e.Owner != s.run.Owner || e.SessionID != s.run.SessionID {
					return result, errInvalidCheckpoint
				}
				cursor = e.Seq
				if e.Modality != api.Summary {
					result.Events = append(result.Events, e)
					continue
				}
				result.Summary = &e
				for len(result.Events) > 0 && result.Events[0].Seq <= e.CoveredThrough {
					result.Events = result.Events[1:]
				}
			}
		}
	}
	if len(result.Events) == 0 || result.Events[len(result.Events)-1].Seq != origin {
		return result, errInvalidCheckpoint
	}
	return result, nil
}
