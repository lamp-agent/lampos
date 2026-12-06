package hands

import (
	"context"
	"net/http"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/identity"
)

func (s *Service) sandboxLeaseHandler(action string) func(http.ResponseWriter, *http.Request, requestIdentity) {
	return func(w http.ResponseWriter, r *http.Request, id requestIdentity) {
		var q wire.SandboxLeaseRequest
		if !decode(w, r, &q) {
			return
		}
		if id.authority != nil {
			act := id.agent.Act
			if id.caller != identity.Runtime || act == nil || q.SessionID != id.session || q.RunID != act.RunID || q.Epoch != act.LeaseEpoch || !canPinSandbox(id.agent) {
				respond(w, nil, api.ErrForbidden)
				return
			}
		}
		respond(w, struct{}{}, s.SandboxLease(r.Context(), id.owner, action, q))
	}
}

func canPinSandbox(c identity.Claims) bool {
	for _, grant := range []string{"computer:personal:wake", "computer:personal:exec", "computer:personal:browser", "computer:personal:install", "computer:personal:desktop", wire.DesktopGUIScope} {
		if c.Allows(grant) {
			return true
		}
	}
	return false
}

type sandboxLeaser interface {
	SandboxLease(context.Context, api.Scope, string, wire.SandboxLeaseRequest) error
}

func (s *Service) SandboxLease(ctx context.Context, owner api.Scope, action string, q wire.SandboxLeaseRequest) error {
	if err := q.Validate(action); err != nil {
		return err
	}
	ref, err := s.ref(ctx, owner)
	if err != nil {
		return err
	}
	if s.cfg.Cluster != nil {
		backend, ok := s.cfg.Cluster.(sandboxLeaser)
		if !ok {
			return ErrUnavailable
		}
		return backend.SandboxLease(ctx, owner, action, q)
	}
	if action == wire.LeaseAcquire {
		d, done, err := s.lockDesktop(ctx, owner)
		if err != nil {
			return err
		}
		defer done()
		if err := s.ensure(ctx, d); err != nil {
			return err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		d.runLeaseCount(time.Now())
		if d.runLeases == nil {
			d.runLeases = make(map[string]time.Time)
		}
		d.runLeases[q.VisitID()] = time.Now().Add(wire.SandboxLeaseTTL)
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	d := s.desks[ref.ID]
	now := time.Now()
	key := q.VisitID()
	if d != nil {
		d.runLeaseCount(now)
		if _, ok := d.runLeases[key]; ok {
			d.last = now
			if action == wire.LeaseRenew {
				d.runLeases[key] = now.Add(wire.SandboxLeaseTTL)
			} else {
				delete(d.runLeases, key)
			}
			return nil
		}
	}
	if action == wire.LeaseRelease {
		return nil
	}
	return api.ErrConflict
}

func (d *desktop) runLeaseCount(now time.Time) int {
	for id, expires := range d.runLeases {
		if !expires.After(now) {
			delete(d.runLeases, id)
		}
	}
	return len(d.runLeases)
}

// The caller holds the desktop gate for its transition. Renewal and release
// may run concurrently, and a new acquire cannot pass that gate.
func (s *Service) hasRunReference(ref Resource) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	d := s.desks[ref.ID]
	return d != nil && d.runLeaseCount(time.Now()) != 0
}

func (s *Service) localLeaseCountLocked(d *desktop, now time.Time) int {
	count := d.runLeaseCount(now)
	for _, l := range s.leases {
		if l.ref == d.ref && l.expires.After(now) {
			count++
		}
	}
	return count
}
