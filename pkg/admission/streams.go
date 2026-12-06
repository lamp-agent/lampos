// Package admission owns resource limits enforced before accepting work.
package admission

import (
	"errors"
	"math"
	"os"
	"runtime/metrics"
	"strconv"
	"sync"

	"github.com/lamp-agent/lampos/api"
)

type StreamClass uint8

const (
	EventStream StreamClass = iota
	MediaStream
	DesktopStream
	MissionStream
)

// StreamLimits apply to all local serving roles in one process.
type StreamLimits struct {
	Process, Tenant, Owner int
}

func DefaultStreamLimits() StreamLimits { return StreamLimits{Process: 4096, Tenant: 256, Owner: 128} }

func streamLimits(getenv func(string) string) (StreamLimits, error) {
	l := DefaultStreamLimits()
	for _, opt := range []struct {
		name string
		dst  *int
	}{
		{"LAMP_STREAM_MAX_PROCESS", &l.Process}, {"LAMP_STREAM_MAX_TENANT", &l.Tenant}, {"LAMP_STREAM_MAX_OWNER", &l.Owner},
	} {
		if raw := getenv(opt.name); raw != "" {
			v, err := strconv.Atoi(raw)
			if err != nil || v < 1 {
				return StreamLimits{}, errors.New(opt.name + " must be a positive integer")
			}
			*opt.dst = v
		}
	}
	return l, nil
}

// ProcessStreams is shared by co-located roles, including lampd's BFF.
var processStreams = sync.OnceValues(func() (*StreamGate, error) {
	l, err := streamLimits(os.Getenv)
	if err != nil {
		return nil, err
	}
	return NewStreamGate(l)
})

func ProcessStreams() (*StreamGate, error) { return processStreams() }

type ownerStreams struct{ total, mission int }

type StreamGate struct {
	mu       sync.Mutex
	limits   StreamLimits
	memory   func() (used, limit uint64)
	total    int
	tenants  map[string]int
	owners   map[api.Scope]ownerStreams
	reserved uint64
}

func NewStreamGate(l StreamLimits) (*StreamGate, error) {
	if l.Process <= 0 || l.Tenant <= 0 || l.Owner <= 0 {
		return nil, errors.New("stream limits must be positive")
	}
	return &StreamGate{limits: l, memory: runtimeMemory, tenants: make(map[string]int), owners: make(map[api.Scope]ownerStreams)}, nil
}

// The Go memory limit uses Sys minus HeapReleased. Read all three counters in
// one sample so changes made by debug.SetMemoryLimit take effect immediately.
func runtimeMemory() (uint64, uint64) {
	s := []metrics.Sample{{Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}, {Name: "/gc/gomemlimit:bytes"}}
	metrics.Read(s)
	return s[0].Value.Uint64() - s[1].Value.Uint64(), s[2].Value.Uint64()
}

type StreamLease struct {
	QueueBytes int
	release    func()
}

// Release is idempotent. Close socket writers before returning their lease.
func (l *StreamLease) Release() { l.release() }

// Acquire charges a verified tenant and owner. Pure byte relays use AcquireRelay
// for a local process reservation while the authenticating hop charges the owner.
func (g *StreamGate) Acquire(o api.Scope, class StreamClass) (*StreamLease, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return g.acquire(o, class)
}

func (g *StreamGate) AcquireRelay(class StreamClass) (*StreamLease, error) {
	return g.acquire(api.Scope{}, class)
}

func (g *StreamGate) acquire(o api.Scope, class StreamClass) (*StreamLease, error) {
	if g == nil {
		var err error
		if g, err = ProcessStreams(); err != nil {
			return nil, err
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	counts := g.owners[o]
	if g.total >= g.limits.Process || g.tenants[o.TenantID] >= g.limits.Tenant || counts.total >= g.limits.Owner || class == MissionStream && counts.mission >= 16 {
		return nil, api.ErrQuotaExceeded
	}
	used, limit := g.memory()
	queue := 512 << 10
	// Keep headroom for in-flight writes and memory outside the stream rings.
	// Outstanding reservations are pessimistic because their pages may be touched
	// between runtime samples. The arithmetic stays bounded for unlimited limits.
	if limit < math.MaxInt64 && (used >= limit-limit/4 || g.reserved >= limit-limit/4-used) {
		queue = 64 << 10
	}
	budget := uint64(queue + 32<<10) // ring metadata and the active writer
	switch class {
	case EventStream, MissionStream:
		budget += uint64(queue) // one in-flight frame alongside the queue
	case MediaStream:
		budget += 8 << 20 // validated images, encoded and decoded frames
	case DesktopStream:
		budget += 8 << 20 // one 4 MiB frame in each direction
	default:
		return nil, api.ErrInvalid
	}
	if limit < math.MaxInt64 {
		hard := limit - limit/10
		if used >= hard || g.reserved >= hard-used || budget > hard-used-g.reserved {
			return nil, api.ErrQuotaExceeded
		}
	}
	if math.MaxUint64-g.reserved < budget {
		return nil, api.ErrQuotaExceeded
	}
	g.total++
	g.reserved += budget
	if o.TenantID != "" {
		g.tenants[o.TenantID]++
		counts.total++
		if class == MissionStream {
			counts.mission++
		}
		g.owners[o] = counts
	}
	return &StreamLease{QueueBytes: queue, release: sync.OnceFunc(func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.total--
		g.reserved -= budget
		if o.TenantID != "" {
			g.tenants[o.TenantID]--
			if g.tenants[o.TenantID] == 0 {
				delete(g.tenants, o.TenantID)
			}
			current := g.owners[o]
			current.total--
			if class == MissionStream {
				current.mission--
			}
			if current.total == 0 {
				delete(g.owners, o)
			} else {
				g.owners[o] = current
			}
		}
	})}, nil
}
