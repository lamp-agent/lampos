package gateway

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type computerClaimKey struct{}
type leaseReleaseKey struct{}
type leaseReleaseToken struct {
	owner        api.Scope
	raw, session string
}

// The claim spans model and tool steps. The first personal operation acquires
// a sandbox reference. Pure text runs and headless workers allocate none.
type computerClaim struct {
	mu      sync.Mutex
	adapter *handsAdapter
	run     store.Run
	life    context.Context
	cancel  context.CancelCauseFunc
	bind    func(context.Context) (context.Context, context.CancelFunc, error)
	mark    func(context.Context, store.Run) error
	done    chan struct{}
}

func (h *handsAdapter) bindComputerClaim(parent context.Context, run store.Run, mark func(context.Context, store.Run) error) (context.Context, func()) {
	life, cancel := context.WithCancelCause(parent)
	p := &computerClaim{adapter: h, run: run, life: life, cancel: cancel, mark: mark}
	return context.WithValue(life, computerClaimKey{}, p), func() {
		cancel(context.Canceled)
		p.mu.Lock()
		done := p.done
		p.mu.Unlock()
		if done != nil {
			<-done
		}
	}
}

func pinPersonalComputer(ctx context.Context, owner api.Scope) error {
	p, ok := ctx.Value(computerClaimKey{}).(*computerClaim)
	if !ok {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.run.Owner != owner {
		return api.ErrForbidden
	}
	if err := p.life.Err(); err != nil {
		return err
	}
	if p.done != nil {
		return nil
	}
	client, err := p.adapter.forOwner(owner)
	if err != nil {
		return err
	}
	signed := p.life
	var stop context.CancelFunc = func() {}
	if p.adapter.signed {
		if p.bind == nil {
			return api.ErrForbidden
		}
		signed, stop, err = p.bind(p.life)
		if err != nil {
			return err
		}
	}
	q := hands.SandboxLeaseRequest{SessionID: p.run.SessionID, RunID: p.run.ID, Epoch: p.run.LeaseEpoch}
	// Retain the last valid token exclusively for releasing this same epoch
	// after committing its terminal step. The SQL run fence is then closed.
	release := leaseReleaseToken{owner: owner}
	if p.adapter.signed {
		release.raw, release.session, err = identity.PassportFromContext(signed)
		if err != nil {
			stop()
			return err
		}
	}
	if !p.run.PersonalComputerUsed && p.mark != nil {
		// Write the fenced intent before a cold wake or tool side effect. A
		// rescuing worker can restore this reference before its next model turn.
		if err := p.mark(ctx, p.run); err != nil {
			stop()
			return err
		}
		p.run.PersonalComputerUsed = true
	}
	// Acquisition can include a cold restore. Use the caller and transport
	// budgets, while retaining the separate run-lifetime identity for renewals.
	request, finish := context.WithCancel(signed)
	detach := context.AfterFunc(ctx, finish)
	agentID := p.run.AgentID()
	if agentID == "" {
		agentID = telemetry.AgentID(ctx)
	}
	acquired := telemetry.TimeStage(ctx, agentID, telemetry.StageSandbox)
	err = client.SandboxLease(request, owner, hands.LeaseAcquire, q)
	acquired()
	detach()
	finish()
	if err != nil {
		stop()
		return err
	}
	p.done = make(chan struct{})
	go p.maintain(client, signed, stop, q, release)
	return nil
}

func (p *computerClaim) maintain(client *hands.Client, ctx context.Context, stop context.CancelFunc, q hands.SandboxLeaseRequest, release leaseReleaseToken) {
	defer close(p.done)
	defer stop()
	defer func() {
		cleanup, finish := context.WithTimeout(context.Background(), 3*time.Second)
		defer finish()
		if p.adapter.signed {
			cleanup = context.WithValue(cleanup, leaseReleaseKey{}, release)
		}
		// On transport failure the limited lease TTL reclaims this exact epoch.
		_ = client.SandboxLease(cleanup, p.run.Owner, hands.LeaseRelease, q)
	}()
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	last := time.Now()
	for {
		select {
		case <-ctx.Done():
			p.cancel(context.Cause(ctx))
			return
		case <-ticker.C:
			request, finish := context.WithTimeout(ctx, 5*time.Second)
			err := client.SandboxLease(request, p.run.Owner, hands.LeaseRenew, q)
			if err == nil && p.adapter.signed {
				var token, session string
				token, session, err = identity.PassportFromContext(request)
				if err == nil {
					release.raw, release.session = token, session
				}
			}
			finish()
			if err == nil {
				last = time.Now()
			} else if errors.Is(err, api.ErrForbidden) || errors.Is(err, api.ErrConflict) || time.Since(last) >= 60*time.Second {
				p.cancel(err)
				return
			}
		}
	}
}
