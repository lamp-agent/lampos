// Package scheduler admits sandbox placements against a fleet's reported
// capacity and its outstanding reservations.
package scheduler

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
)

var (
	ErrCapacity = fault.Limit(time.Second, errors.New("no healthy computer node has sufficient capacity"))
	ErrReleased = errors.New("computer reservation already released")
	ErrNotFound = errors.New("computer scheduler record not found")
)

const (
	Binpack = "binpack"
	Spread  = "spread"
)

type Config struct {
	Strategy        string
	TargetWatermark float64
	HeartbeatTTL    time.Duration
}

func (c Config) normalize() (Config, error) {
	if c.Strategy == "" {
		c.Strategy = Binpack
	}
	if c.TargetWatermark == 0 {
		c.TargetWatermark = 0.75
	}
	if c.HeartbeatTTL == 0 {
		c.HeartbeatTTL = 30 * time.Second
	}
	if (c.Strategy != Binpack && c.Strategy != Spread) || !(c.TargetWatermark > 0 && c.TargetWatermark <= 1) || c.HeartbeatTTL < time.Microsecond {
		return Config{}, api.ErrInvalid
	}
	return c, nil
}

type Resources struct {
	CPUMillis   int64
	MemoryBytes int64
	DiskBytes   int64
}

func (r Resources) nonnegative() bool {
	return r.CPUMillis >= 0 && r.MemoryBytes >= 0 && r.DiskBytes >= 0
}

func (r Resources) positive() bool {
	return r.CPUMillis > 0 && r.MemoryBytes > 0 && r.DiskBytes >= 0
}

func (r Resources) add(d Resources) Resources {
	return Resources{r.CPUMillis + d.CPUMillis, r.MemoryBytes + d.MemoryBytes, r.DiskBytes + d.DiskBytes}
}

func (r Resources) subtract(d Resources) Resources {
	return Resources{r.CPUMillis - d.CPUMillis, r.MemoryBytes - d.MemoryBytes, r.DiskBytes - d.DiskBytes}
}

func validID(s string) bool {
	return len(s) > 0 && len(s) <= 256 && utf8.ValidString(s) && strings.TrimSpace(s) == s && strings.IndexFunc(s, unicode.IsControl) == -1
}

// Node IDs also identify a single segment in the authenticated node URI.
func validNodeID(id string) bool {
	return validID(id) && len(id) <= 128 && id != "." && id != ".." && !strings.ContainsAny(id, "/\\")
}

// OtherUsed covers resources outside this scheduler's reservations, including
// idle local snapshot cache blocks. A heartbeat never overwrites commitments.
type Node struct {
	DataRegion      string
	ID              string
	Capacity        Resources
	OtherUsed       Resources
	ActiveSandboxes int
	MemoryPressure  bool
}

func region(s string) string {
	if s == "" {
		return api.DefaultDataRegion
	}
	return s
}

func (n Node) validate() error {
	if !api.ValidDataRegion(region(n.DataRegion)) || !validNodeID(n.ID) || !n.Capacity.positive() || !n.OtherUsed.nonnegative() || !n.Capacity.subtract(n.OtherUsed).nonnegative() || n.ActiveSandboxes < 0 {
		return api.ErrInvalid
	}
	return nil
}

type NodeStatus struct {
	Node
	Reserved      Resources
	Reservations  int
	Draining      bool
	LastHeartbeat time.Time
}

func (n NodeStatus) Healthy(now time.Time, ttl time.Duration) bool {
	return !n.Draining && !n.LastHeartbeat.IsZero() && !now.Before(n.LastHeartbeat) && now.Sub(n.LastHeartbeat) < ttl
}

// PreferredNode comes from the authenticated sandbox's local cache metadata.
// The lifecycle controller owns restoring the durable copy after a cache miss.
type Request struct {
	poolSlot      bool
	DataRegion    string
	Owner         api.Scope
	SandboxID     string
	OperationID   string
	PreferredNode string
	// AvoidNode is the previous cache host after a local resume failure.
	// A fresh generation can still boot there when no other node has room.
	AvoidNode string
	Resources Resources
}

func (r Request) validate() error {
	if !api.ValidDataRegion(region(r.DataRegion)) || r.Owner.Validate() != nil || !validID(r.SandboxID) || !validID(r.OperationID) || (r.PreferredNode != "" && !validNodeID(r.PreferredNode)) || (r.AvoidNode != "" && (!validNodeID(r.AvoidNode) || r.AvoidNode == r.PreferredNode)) || !r.Resources.positive() {
		return api.ErrInvalid
	}
	return nil
}

type Placement struct {
	NodeID, SandboxID, OperationID string
	Resources                      Resources
}

type Allocator interface {
	Reserve(context.Context, Request) (Placement, error)
	Release(context.Context, api.Scope, string, string) error
	CanResume(context.Context, api.Scope, string, string) (bool, error)
}

type Coordinator interface {
	Allocator
	Heartbeat(context.Context, Node) error
	SetDraining(context.Context, string, bool) error
	Nodes(context.Context) ([]NodeStatus, error)
}

// admits checks available capacity before subtracting again, preventing
// overflow even when a node shrinks below what was already reserved.
func (n NodeStatus) admits(r Resources) bool {
	free := n.Capacity.subtract(n.OtherUsed)
	if !free.nonnegative() {
		return false
	}
	free = free.subtract(n.Reserved)
	return free.CPUMillis >= r.CPUMillis && free.MemoryBytes >= r.MemoryBytes && free.DiskBytes >= r.DiskBytes
}

func projected(n NodeStatus, r Resources) float64 {
	used := n.OtherUsed.add(n.Reserved).add(r)
	fraction := math.Max(float64(used.CPUMillis)/float64(n.Capacity.CPUMillis), float64(used.MemoryBytes)/float64(n.Capacity.MemoryBytes))
	if n.Capacity.DiskBytes > 0 {
		fraction = math.Max(fraction, float64(used.DiskBytes)/float64(n.Capacity.DiskBytes))
	}
	return fraction
}

// Within the binpack target prefer the fullest node. If every candidate
// exceeds the target, minimize overshoot. Spread always minimizes utilization.
func choose(c Config, req Request, nodes []NodeStatus, now time.Time) (NodeStatus, error) {
	var best NodeStatus
	var bestTier int
	var bestScore float64
	var bestActive int
	for _, n := range nodes {
		if region(n.DataRegion) != region(req.DataRegion) || !n.Healthy(now, c.HeartbeatTTL) || !n.admits(req.Resources) {
			continue
		}
		if n.ID == req.PreferredNode {
			return n, nil
		}
		load := projected(n, req.Resources)
		active := max(n.ActiveSandboxes, n.Reservations)
		tier, score := 1, -load
		if c.Strategy == Binpack && load <= c.TargetWatermark {
			tier, score = 2, load
			if active > 0 {
				tier++
			}
		}
		if n.ID == req.AvoidNode {
			tier = 0
		}
		tie := n.ID < best.ID
		if c.Strategy == Spread && active != bestActive {
			tie = active < bestActive
		}
		if best.ID == "" || tier > bestTier || (tier == bestTier && (score > bestScore || score == bestScore && tie)) {
			best, bestTier, bestScore, bestActive = n, tier, score, active
		}
	}
	if best.ID == "" {
		return NodeStatus{}, ErrCapacity
	}
	return best, nil
}
