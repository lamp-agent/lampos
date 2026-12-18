package app

import (
	"context"
	"crypto/sha256"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/sse"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// Feeds live only within the watch for one durable projection. Never use a
// browser's presentation cursor or a plaintext credential as a registry key.
type projectionGrant struct {
	viewer     api.SessionViewer
	agent      string
	credential [sha256.Size]byte
	deadline   time.Time
}

func (o principal) streamGrant() (projectionGrant, time.Time) {
	until := o.expires
	// The gateway reports a relative millisecond TTL. Round longer grants DOWN
	// to a common conservative bound to absorb handshake jitter. Keep the
	// original monotonic component for enforcement, and short grants exact.
	if time.Until(until) > time.Second {
		const precision = 100 * time.Millisecond
		until = until.Add(-(time.Duration(until.Nanosecond()) % precision))
	}
	return projectionGrant{viewer: o.viewer, agent: o.agent, credential: sha256.Sum256([]byte(o.auth)), deadline: until.UTC()}, until
}

type projectionFeed struct {
	source             uint64
	life               *sse.Lifetime
	ready, start, done chan struct{}
	startOnce          sync.Once
	status             int // published by closing ready
	code               string
	members            map[*sse.Lifetime]struct{} // guarded by Server.mu
}

// joinProjection also coalesces concurrent handshakes. The only fan-out is
// the existing wake signal: every reader independently pages committed data.
// The caller holds its watch and its own stream admission until release.
func (a *Server) joinProjection(life *sse.Lifetime, o principal, source uint64) (*projectionFeed, func()) {
	key, until := o.streamGrant()
	view := o.key()
	a.mu.Lock()
	w := a.watches[view]
	f := w.feeds[key]
	// An older gateway subscription is compatible with any later committed
	// source cursor. A newer one cannot fill an earlier missing prefix.
	if f == nil || !f.life.Active() || f.source > source {
		detached := telemetry.Carry(context.Background(), life.Context())
		f = &projectionFeed{
			source: source, life: sse.NewLifetime(detached, until),
			ready: make(chan struct{}), start: make(chan struct{}), done: make(chan struct{}),
			members: make(map[*sse.Lifetime]struct{}),
		}
		if w.feeds == nil {
			w.feeds = make(map[projectionGrant]*projectionFeed)
		}
		w.feeds[key] = f
		go a.consumeProjection(w, key, f, o)
	}
	f.members[life] = struct{}{}
	a.mu.Unlock()
	// A canceled socket may still be unwinding a blocked write. Stop its
	// interest immediately and let the handler join that cleanup on return.
	leave := sync.OnceFunc(func() {
		a.mu.Lock()
		delete(f.members, life)
		last := len(f.members) == 0
		if last && w.feeds[key] == f {
			delete(w.feeds, key)
		}
		a.mu.Unlock()
		if last {
			f.life.Close()
			<-f.done
		}
	})
	stop := context.AfterFunc(life.Context(), leave)
	return f, func() {
		stop()
		leave()
	}
}

// A shortened grant is authoritative for every reader using that exact
// credential. A single tab's transport timeout never shortens another tab.
func (a *Server) tightenProjection(f *projectionFeed, until time.Time) {
	if until.IsZero() {
		return
	}
	if bound := f.life.Deadline(); !bound.IsZero() && !until.Before(bound) {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	f.life.Tighten(until)
	for member := range f.members {
		member.Tighten(until)
	}
}

func (a *Server) consumeProjection(w *watch, key projectionGrant, f *projectionFeed, o principal) {
	defer func() {
		// Disconnect the finished feed before waking browsers. A reconnect must
		// open from the latest durable checkpoint even if old tabs still drain.
		a.mu.Lock()
		if w.feeds[key] == f {
			delete(w.feeds, key)
		}
		a.mu.Unlock()
		close(f.done)
	}()
	route := "/v1/agent-api/sessions/" + url.PathEscape(o.session) + "/stream?after_seq=" + strconv.FormatUint(f.source, 10)
	start := time.Now()
	up, err := a.get(f.life.Context(), route, o.auth)
	f.status, f.code = http.StatusBadGateway, "agent_stream_unavailable"
	if err != nil {
		if !f.life.Active() {
			f.status, f.code = http.StatusUnauthorized, "session_unavailable"
		}
		close(f.ready)
		return
	}
	defer up.Body.Close()
	f.status = up.StatusCode
	if f.status == http.StatusOK {
		var deadline time.Time
		deadline, f.status = authorizationDeadline(up.Header, start)
		f.code = "session_unavailable"
		f.life.Tighten(deadline)
	}
	close(f.ready)
	if f.status != http.StatusOK {
		return
	}
	// Start once a downstream socket has accepted its initial frame. Neither
	// credential validation nor ingestion holds the registry lock during I/O.
	select {
	case <-f.life.Context().Done():
		return
	case <-f.start:
	}
	// Gateway consumes Valkey watermarks. Each replica ingests its authenticated
	// SSE and wakes local readers even when a peer already projected the event.
	// Readers resume from their own UI cursors.
	_ = a.ingest(f.life, o, up.Body)
}
