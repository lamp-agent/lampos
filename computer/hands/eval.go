package hands

import (
	"context"
	"maps"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/api/traffic"
)

type evalDriver interface {
	SetupEvaluation(context.Context, Resource, wire.EvalSetupRequest) error
	ApplyEvaluation(context.Context, Resource, wire.EvalActionRequest) error
	ProbeEvaluation(context.Context, Resource, wire.ProbeRequest) (wire.ProbeResult, error)
}

type evalSandbox struct {
	ref  Resource
	gate chan struct{}
	// Guarded by gate. An empty fingerprint during cleanup is never usable.
	fingerprint string
	swe         wire.SWERef
	last        time.Time
}

type evalAccess int

const (
	useEval evalAccess = iota
	createEval
	disposeEval
)

func (s *Service) acquireEval(ctx context.Context, owner api.Scope, session, run string, access evalAccess) (*evalSandbox, func(), error) {
	if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
		return nil, nil, err
	}
	if !s.cfg.EnableEval {
		return nil, nil, api.ErrForbidden
	}
	if owner.Validate() != nil || !validEvalID(session) || !validEvalID(run) {
		return nil, nil, api.ErrInvalid
	}
	host, err := wire.HomeHost(owner, s.cfg.Hosts)
	if err != nil {
		return nil, nil, err
	}
	if host != s.cfg.HostID {
		return nil, nil, ErrWrongHost
	}
	key := digest(wire.OwnerKey(owner), session, run)
	s.mu.Lock()
	if s.ctx.Err() != nil {
		s.mu.Unlock()
		return nil, nil, ErrUnavailable
	}
	e := s.eval[key]
	reserved := false
	if e == nil && access == createEval {
		if len(s.eval) >= s.cfg.MaxDesktops {
			s.mu.Unlock()
			return nil, nil, ErrCapacity
		}
		e = &evalSandbox{ref: Resource{ID: "lamp-eval-" + digest(s.cfg.HostID, key)[:40], Host: s.cfg.HostID, OwnerKey: key, Lane: wire.EvalLane}, gate: make(chan struct{}, 1)}
		e.gate <- struct{}{}
		reserved = true
		s.eval[key] = e
	}
	s.mu.Unlock()
	if e == nil {
		if access == disposeEval {
			return nil, nil, nil
		}
		return nil, nil, api.ErrForbidden
	}
	if !reserved {
		select {
		case e.gate <- struct{}{}:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
	unlock := func() { e.last = time.Now(); <-e.gate }
	s.mu.Lock()
	current := s.eval[key] == e && s.ctx.Err() == nil
	s.mu.Unlock()
	if !current || access == useEval && e.fingerprint == "" {
		unlock()
		return nil, nil, api.ErrForbidden
	}
	// A request may have waited behind a slow action after its first lease
	// check. Revalidate under this workspace's gate before dispatching it.
	if check, ok := ctx.Value(evalLeaseKey{}).(func(context.Context) error); ok {
		if err := check(ctx); err != nil {
			if reserved {
				s.mu.Lock()
				delete(s.eval, key)
				s.mu.Unlock()
			}
			<-e.gate
			return nil, nil, err
		}
	}
	return e, unlock, nil
}

func validEvalID(id string) bool {
	return len(id) > 0 && len(id) <= 256 && utf8.ValidString(id) && strings.TrimSpace(id) == id && !strings.ContainsFunc(id, func(r rune) bool { return r < 0x20 || r == 0x7f })
}

// The caller holds the sandbox gate. Keep failed removals reserved for the reaper.
func (s *Service) dropEval(ctx context.Context, e *evalSandbox) error {
	e.fingerprint = ""
	if err := s.local.Remove(ctx, e.ref); err != nil {
		return err
	}
	s.mu.Lock()
	if s.eval[e.ref.OwnerKey] == e {
		delete(s.eval, e.ref.OwnerKey)
	}
	s.mu.Unlock()
	return nil
}

func (s *Service) reapEval(now time.Time, closing bool) {
	s.mu.Lock()
	entries := maps.Clone(s.eval)
	s.mu.Unlock()
	for _, e := range entries {
		if closing {
			e.gate <- struct{}{}
		} else {
			select {
			case e.gate <- struct{}{}:
			default:
				continue
			}
		}
		s.mu.Lock()
		current := s.eval[e.ref.OwnerKey] == e
		s.mu.Unlock()
		if current && (closing || e.fingerprint == "" || now.Sub(e.last) >= s.cfg.IdleTimeout) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = s.dropEval(ctx, e)
			cancel()
		}
		<-e.gate
	}
}

func (s *Service) SetupEval(parent context.Context, owner api.Scope, q wire.EvalSetupRequest) error {
	backend, ok := s.driver.(evalDriver)
	if !ok {
		return ErrUnavailable
	}
	if !s.cfg.EnableEval {
		return api.ErrForbidden
	}
	if err := validateEvalSetup(q); err != nil {
		return err
	}
	ctx, cancel, err := s.deadline(parent, 0)
	if err != nil {
		return err
	}
	defer cancel()
	e, done, err := s.acquireEval(ctx, owner, q.SessionID, q.RunID, createEval)
	if err != nil {
		return err
	}
	defer done()
	hash := evalSetupHash(q)
	if e.fingerprint != "" {
		if e.fingerprint != hash {
			return api.ErrConflict
		}
		return nil
	}
	if err = s.local.Warm(ctx, e.ref); err == nil {
		err = s.local.call(ctx, "setup_evaluation", func(ctx context.Context) error { return backend.SetupEvaluation(ctx, e.ref, q) })
	}
	if err != nil {
		clean, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_ = s.dropEval(clean, e)
		return err
	}
	if q.SWE != nil {
		e.swe = *q.SWE
	}
	e.fingerprint = hash
	return nil
}

func (s *Service) EvalAction(parent context.Context, owner api.Scope, q wire.EvalActionRequest) error {
	if err := q.Validate(); err != nil {
		return err
	}
	ctx, cancel, err := s.deadline(parent, 0)
	if err != nil {
		return err
	}
	defer cancel()
	e, done, err := s.acquireEval(ctx, owner, q.SessionID, q.RunID, useEval)
	if err != nil {
		return err
	}
	defer done()
	return s.local.call(ctx, "apply_evaluation", func(ctx context.Context) error { return s.driver.(evalDriver).ApplyEvaluation(ctx, e.ref, q) })
}

func (s *Service) Probe(parent context.Context, owner api.Scope, q wire.ProbeRequest) (wire.ProbeResult, error) {
	if err := q.Validate(); err != nil {
		return wire.ProbeResult{}, err
	}
	ctx, cancel, err := s.deadline(parent, 0)
	if err != nil {
		return wire.ProbeResult{}, err
	}
	defer cancel()
	e, done, err := s.acquireEval(ctx, owner, q.SessionID, q.RunID, useEval)
	if err != nil {
		return wire.ProbeResult{}, err
	}
	defer done()
	return localResult(ctx, s.local, "probe_evaluation", func(ctx context.Context) (wire.ProbeResult, error) {
		return s.driver.(evalDriver).ProbeEvaluation(ctx, e.ref, q)
	})
}

func (s *Service) CloseEval(parent context.Context, owner api.Scope, session, run string) error {
	ctx, cancel, err := s.deadline(parent, 0)
	if err != nil {
		return err
	}
	defer cancel()
	e, done, err := s.acquireEval(ctx, owner, session, run, disposeEval)
	if err != nil || e == nil {
		return err
	}
	defer done()
	return s.dropEval(ctx, e)
}
