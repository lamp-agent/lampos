// Package speculative coalesces explicitly authorized, read-only tool calls.
// It owns no dispatch authority. Both paths must apply the current profile,
// grant, lease, approval and quota checks before dispatching or consuming data.
package speculative

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const (
	cacheTTL       = 15 * time.Second
	maxEntries     = 128
	maxWorkers     = 32
	maxResultBytes = 256 << 10
)

// Request is assembled by the authorized dispatcher. Effect and RemoteHTTP
// come from the adapter registry, never from the model. Generation must read
// the scoped authoritative counter and return usable=false during any write.
type Request struct {
	Owner                                        api.Scope
	SessionID, AgentID, Profile, Snapshot, RunID string
	Step                                         int
	Name, Arguments                              string
	Effect                                       api.SideEffectClass
	RemoteHTTP                                   bool
	Generation                                   func(context.Context) (gen uint64, usable bool, err error)
}

// The synchronous lookup identifies a pending reservation. The generation
// completes the key once the asynchronous storage read returns. No consumer
// can use the reservation without matching the generation.
type reservation struct {
	owner                                        api.Scope
	session, agent, profile, snapshot, run, tool string
	step                                         int
	remote                                       bool
	args                                         [sha256.Size]byte
}

func (r Request) key(ctx context.Context) (reservation, bool) {
	if r.Effect != api.ReadOnly || r.Generation == nil || r.Owner.Validate() != nil ||
		r.SessionID == "" || r.AgentID == "" || r.Profile == "" || r.Snapshot == "" ||
		r.RunID == "" || r.Step < 1 || r.Name == "" || ctx.Err() != nil {
		return reservation{}, false
	}
	args, ok := argumentHash(r.Arguments)
	if !ok || !r.permitted(ctx) {
		return reservation{}, false
	}
	return reservation{r.Owner, r.SessionID, r.AgentID, r.Profile, r.Snapshot, r.RunID, r.Name, r.Step, r.RemoteHTTP, args}, true
}

func (r Request) permitted(ctx context.Context) bool {
	if ctx.Err() != nil || ifc.Err(ctx) != nil {
		return false
	}
	s := ifc.Snapshot(ctx)
	if r.Name == "web_fetch" {
		// Even a clean model turn cannot initiate a speculative fetch to
		// an arbitrary target. Require a domain grant or exact search hit.
		s.IsTainted = true
	}
	return !s.RiskyEgress(r.Name, r.Arguments) && !(r.RemoteHTTP && s.RiskyRemoteEgress(r.Arguments))
}

type SpeculativeExecutor struct {
	allow   func() bool
	ttl     time.Duration
	mu      sync.Mutex
	entries map[reservation]*InFlightPromise
	workers int
}

type prefetchKey struct{}

// IsPrefetch lets adapters reserve upstream capacity for committed work.
// This marker never authorizes an invocation or changes its grants.
func IsPrefetch(ctx context.Context) bool {
	return ctx.Value(prefetchKey{}) == true
}

func New(allow func() bool) *SpeculativeExecutor {
	return &SpeculativeExecutor{allow: allow, ttl: cacheTTL, entries: make(map[reservation]*InFlightPromise)}
}

// InFlightPromise publishes immutable fields by closing ready (generation)
// and done (result). Cancellation always wins over a completed result.
type InFlightPromise struct {
	ctx           context.Context
	cancel        context.CancelFunc
	ready, done   chan struct{}
	gen           uint64
	start, finish time.Time
	result        json.RawMessage
}

// Cancel abandons this hint, including any completed cached result.
func (p *InFlightPromise) Cancel() {
	if p != nil {
		p.cancel()
	}
}

// Prefetch registers the promise before returning, without waiting on storage
// or a worker slot. Its lifetime cannot outlast the caller's turn or the TTL.
func (e *SpeculativeExecutor) Prefetch(ctx context.Context, r Request, read func(context.Context) (json.RawMessage, error)) *InFlightPromise {
	if e == nil || read == nil {
		return nil
	}
	key, ok := r.key(ctx)
	if !ok {
		return nil
	}
	if e.allow != nil && !e.allow() {
		telemetry.RecordPrewarm(ctx, "tool", "shed")
		return nil
	}
	e.mu.Lock()
	if p := e.entries[key]; p != nil && p.ctx.Err() == nil {
		e.mu.Unlock()
		return p
	}
	if len(e.entries) >= maxEntries || e.workers >= maxWorkers {
		e.mu.Unlock()
		telemetry.RecordPrewarm(ctx, "tool", "shed")
		return nil
	}
	work, cancel := context.WithTimeout(ctx, e.ttl)
	p := &InFlightPromise{ctx: work, cancel: cancel, ready: make(chan struct{}), done: make(chan struct{})}
	e.entries[key] = p
	e.workers++
	e.mu.Unlock()
	context.AfterFunc(work, func() {
		e.mu.Lock()
		if e.entries[key] == p {
			delete(e.entries, key)
		}
		e.mu.Unlock()
	})
	go e.run(p, r, read)
	return p
}

func (e *SpeculativeExecutor) run(p *InFlightPromise, r Request, read func(context.Context) (json.RawMessage, error)) {
	ctx, span := telemetry.StartPrewarm(p.ctx, "tool")
	var err error
	defer func() {
		// A faulty speculative adapter must not terminate the runtime. Never
		// log its panic payload, which may contain private tool arguments.
		if recover() != nil {
			err = api.ErrInvalid
		}
		if p.result == nil || err != nil {
			p.Cancel()
		}
		telemetry.End(span, err)
		e.mu.Lock()
		e.workers--
		e.mu.Unlock()
	}()
	if ctx.Err() != nil {
		return
	}
	var usable bool
	p.gen, usable, err = r.Generation(ctx)
	if err != nil || !usable || !r.permitted(ctx) {
		return
	}
	if e.allow != nil && !e.allow() {
		telemetry.RecordPrewarm(ctx, "tool", "shed")
		return
	}
	p.start = time.Now()
	close(p.ready)
	raw, err := read(context.WithValue(ctx, prefetchKey{}, true))
	p.finish = time.Now()
	if err != nil || ctx.Err() != nil || len(raw) > maxResultBytes || !json.Valid(raw) || !p.matches(ctx, r) {
		return
	}
	p.result = bytes.Clone(raw)
	close(p.done)
}

func (p *InFlightPromise) matches(ctx context.Context, r Request) bool {
	if ctx.Err() != nil || p.ctx.Err() != nil {
		return false
	}
	gen, usable, err := r.Generation(ctx)
	if err != nil || ctx.Err() != nil {
		return false
	}
	if !usable || p.gen != gen {
		// A monotonic counter cannot return to the old generation. Free
		// the slot immediately so a new hint can start a fresh read.
		p.Cancel()
		return false
	}
	return p.ctx.Err() == nil && r.permitted(ctx)
}

// Join returns a private copy or a miss. A miss must follow the ordinary
// dispatch path. A canceled waiter cannot cancel other authorized waiters.
func (e *SpeculativeExecutor) Join(ctx context.Context, r Request) (json.RawMessage, bool) {
	if e == nil {
		return nil, false
	}
	key, ok := r.key(ctx)
	if !ok {
		return nil, false
	}
	joined := time.Now()
	e.mu.Lock()
	p := e.entries[key]
	e.mu.Unlock()
	if p == nil || !p.wait(ctx, r) {
		telemetry.RecordPrewarm(ctx, "tool", "miss")
		return nil, false
	}
	// For a completed hit, idle cache age is not time saved.
	saved := min(joined.Sub(p.start), p.finish.Sub(p.start))
	telemetry.RecordSpeculativeHit(ctx, r.Name, max(saved, 0))
	telemetry.RecordPrewarm(ctx, "tool", "hit")
	return bytes.Clone(p.result), true
}

func (p *InFlightPromise) wait(ctx context.Context, r Request) bool {
	select {
	case <-ctx.Done():
		return false
	case <-p.ctx.Done():
		return false
	case <-p.ready:
	}
	select {
	case <-p.done:
	default:
		// Avoid waiting for a superseded in-flight read.
		if !p.matches(ctx, r) {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-p.ctx.Done():
			return false
		case <-p.done:
		}
	}
	return p.matches(ctx, r)
}
