package engine

import (
	"context"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

func (s *runStep) maintainMemory(ctx context.Context) error {
	if s.run.Kind != store.KindMemoryWeave {
		return errInvalidCheckpoint
	}
	if s.in.ConsolidateMemory {
		return s.consolidateMemory(ctx)
	}
	if s.in.WeaveStart == 0 || s.in.WeaveEnd < s.in.WeaveStart || s.in.WeaveEnd-s.in.WeaveStart >= 64 || s.in.WeaveEnd > s.session.LastSeq {
		return errInvalidCheckpoint
	}
	if s.h.cfg.WeaveMemory == nil {
		return errors.New("memory weaver unavailable")
	}
	if err := s.h.cfg.WeaveMemory(ctx, s.run, s.session, s.profile, s.in.WeaveStart, s.in.WeaveEnd); err != nil {
		return err
	}
	return s.commit(ctx, store.RunStep{Status: store.RunCompleted}, nil)
}

func (s *runStep) consolidateMemory(ctx context.Context) error {
	if s.in.WeaveStart != 0 || s.in.WeaveEnd != 0 {
		return errInvalidCheckpoint
	}
	if s.h.cfg.ConsolidateMemory == nil {
		return errors.New("memory consolidation unavailable")
	}
	if defcon.Current() >= defcon.CoreSurvival {
		return s.remoteWake(ctx, "", time.Minute)
	}
	err := s.h.cfg.ConsolidateMemory(ctx, s.run, s.session, s.profile)
	if errors.Is(err, memory.ErrConsolidationPaused) {
		return s.remoteWake(ctx, "", time.Minute)
	}
	if err != nil {
		return err
	}
	return s.commit(ctx, store.RunStep{Status: store.RunCompleted}, nil)
}
