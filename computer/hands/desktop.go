package hands

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

func (s *Service) expireLocked(now time.Time) {
	for id, l := range s.leases {
		if !now.Before(l.expires) {
			if l.cancel != nil {
				l.cancel()
				if d := s.desks[l.ref.ID]; d != nil && l.expires.After(d.last) {
					d.last = l.expires
				}
			}
			delete(s.leases, id)
		}
	}
}

func (s *Service) revoke(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revokeLocked(id)
}

func (s *Service) revokeIfNoViewer(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, l := range s.leases {
		if l.ref.ID == id && l.cancel != nil && l.expires.After(time.Now()) {
			return api.ErrConflict
		}
	}
	s.revokeLocked(id)
	return nil
}

func (s *Service) revokeLocked(id string) {
	for k, l := range s.leases {
		if l.ref.ID == id {
			if l.cancel != nil {
				l.cancel()
			}
			delete(s.leases, k)
		}
	}
}

func (s *Service) release(ref Resource, id, session string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.leases[id]
	if l == nil || l.ref != ref || l.session != session {
		return api.ErrForbidden
	}
	if l.cancel != nil {
		l.cancel()
	}
	delete(s.leases, id)
	return nil
}

func (s *Service) issue(ref Resource, q wire.DesktopRequest) (string, time.Time, error) {
	control := q.Action == "takeover"
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireLocked(time.Now())
	count := 0
	for _, l := range s.leases {
		if l.ref == ref {
			count++
			if control && l.control {
				return "", time.Time{}, api.ErrConflict
			}
		}
	}
	if count >= 8 {
		return "", time.Time{}, ErrCapacity
	}
	id := freshID()
	expiry := time.Now().UTC().Add(s.cfg.LeaseTTL)
	s.leases[id] = &lease{ref: ref, session: q.SessionID, agent: q.AgentID, version: q.AgentVersion, expires: expiry, control: control}
	return id, expiry, nil
}

type stream struct {
	io.ReadWriteCloser
	cleanup func()
	once    sync.Once
}

func (c *stream) Close() error {
	c.once.Do(c.cleanup)
	return nil
}

func (s *Service) OpenStream(ctx context.Context, owner api.Scope, sessionID, id string) (io.ReadWriteCloser, error) {
	return s.openStream(ctx, owner, sessionID, id, "", 0)
}

func (s *Service) openStream(ctx context.Context, owner api.Scope, sessionID, id, agent string, version int) (io.ReadWriteCloser, error) {
	return s.openLeaseStream(ctx, owner, sessionID, id, agent, version, 0)
}

func (s *Service) openLeaseStream(ctx context.Context, owner api.Scope, sessionID, id, agent string, version, port int) (io.ReadWriteCloser, error) {
	if !wire.ValidSessionID(sessionID) || requestSession(ctx) != "" && requestSession(ctx) != sessionID {
		return nil, api.ErrForbidden
	}
	ref, err := s.ref(ctx, owner)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.expireLocked(time.Now())
	l := s.leases[id]
	if l == nil || l.ref != ref || l.session != sessionID || agent != "" && (l.agent != agent || l.version != version) || l.cancel != nil {
		s.mu.Unlock()
		return nil, api.ErrForbidden
	}
	live, cancel := context.WithDeadline(ctx, l.expires)
	l.cancel = cancel
	s.mu.Unlock()
	stop := context.AfterFunc(s.ctx, cancel)
	end := func() {
		stop()
		cancel()
		s.mu.Lock()
		if s.leases[id] == l {
			if d := s.desks[l.ref.ID]; d != nil {
				d.last = time.Now()
			}
			delete(s.leases, id)
		}
		s.mu.Unlock()
	}
	var c io.ReadWriteCloser
	if port != 0 {
		c, err = s.dialPreview(live, owner, port)
	} else if s.cfg.Cluster != nil {
		c, err = s.cfg.Cluster.Stream(live, owner, l.control)
	} else {
		c, err = s.local.Stream(live, ref, l.control)
	}
	if err != nil {
		end()
		return nil, err
	}
	w := &stream{ReadWriteCloser: c}
	w.cleanup = func() {
		end()
		_ = c.Close()
	}
	context.AfterFunc(live, func() {
		_ = w.Close()
	})
	return w, nil
}

func (s *Service) reaper() {
	defer s.wg.Done()
	t := time.NewTicker(s.cfg.ReapInterval)
	defer t.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case now := <-t.C:
			s.reap(now)
		}
	}
}

// Called under s.mu both when selecting candidates and before acquiring a gate.
func (s *Service) idleLocked(d *desktop, now time.Time) bool {
	if d.users != 0 || d.runLeaseCount(now) != 0 {
		return false
	}
	if d.cleanupPending {
		return true
	}
	if !d.speculativeUntil.IsZero() {
		return !now.Before(d.speculativeUntil)
	}
	return now.Sub(d.last) >= s.cfg.IdleTimeout
}

func (s *Service) reap(now time.Time) {
	s.reapEval(now, false)
	s.mu.Lock()
	s.expireLocked(now)
	leased := map[string]bool{}
	for _, l := range s.leases {
		leased[l.ref.ID] = true
	}
	var idle []*desktop
	for _, d := range s.desks {
		if leased[d.ref.ID] || !s.idleLocked(d, now) {
			continue
		}
		idle = append(idle, d)
	}
	s.mu.Unlock()
	for _, d := range idle {
		if s.ctx.Err() != nil {
			return
		}
		// Reserve only the next candidate. Checking a slow daemon for one
		// owner must not block a wakeup for every other idle desktop.
		s.mu.Lock()
		if s.desks[d.ref.ID] != d || !s.idleLocked(d, now) {
			s.mu.Unlock()
			continue
		}
		pinned := false
		for _, l := range s.leases {
			if l.ref == d.ref {
				pinned = true
				break
			}
		}
		if pinned {
			s.mu.Unlock()
			continue
		}
		select {
		case d.gate <- struct{}{}:
			d.users++
		default:
			s.mu.Unlock()
			continue
		}
		s.mu.Unlock()
		ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
		err := s.local.Transition(ctx, d.ref, d.idleAction())
		if err == nil {
			s.deactivate(d)
		}
		cancel()
		s.mu.Lock()
		s.dropDesktopUserLocked(d)
		<-d.gate
		s.mu.Unlock()
	}
}
