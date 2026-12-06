package scheduler

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
)

type reservationKey struct {
	owner              api.Scope
	sandbox, operation string
}

type reservation struct {
	request   Request
	placement Placement
	released  bool
}

type Memory struct {
	mu           sync.Mutex
	cfg          Config
	now          func() time.Time
	nodes        map[string]NodeStatus
	reservations map[reservationKey]reservation
	poolSlots    map[string]memorySlot
	poolPolicies map[string]string
	poolLive     map[string]map[string]struct{}
	poolClaims   map[reservationKey]string
}

func NewMemory(c Config) (*Memory, error) {
	c, err := c.normalize()
	if err != nil {
		return nil, err
	}
	return &Memory{cfg: c, now: time.Now, nodes: make(map[string]NodeStatus), reservations: make(map[reservationKey]reservation),
		poolSlots: make(map[string]memorySlot), poolPolicies: make(map[string]string), poolLive: make(map[string]map[string]struct{}), poolClaims: make(map[reservationKey]string)}, nil
}

func (m *Memory) Heartbeat(ctx context.Context, n Node) error {
	if err := n.validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	s := m.nodes[n.ID]
	if s.ID != "" && region(s.DataRegion) != region(n.DataRegion) {
		return api.ErrConflict
	}
	s.Node, s.LastHeartbeat = n, m.now()
	m.nodes[n.ID] = s
	return nil
}

func (m *Memory) SetDraining(ctx context.Context, id string, draining bool) error {
	if !validNodeID(id) {
		return api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	s, ok := m.nodes[id]
	if !ok {
		return ErrNotFound
	}
	s.Draining = draining
	m.nodes[id] = s
	return nil
}

func (m *Memory) nodesLocked() []NodeStatus {
	out := make([]NodeStatus, 0, len(m.nodes))
	for _, n := range m.nodes {
		out = append(out, n)
	}
	return out
}

func (m *Memory) Nodes(ctx context.Context) ([]NodeStatus, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := m.nodesLocked()
	slices.SortFunc(out, func(a, b NodeStatus) int { return strings.Compare(a.ID, b.ID) })
	return out, nil
}

func (m *Memory) Reserve(ctx context.Context, r Request) (Placement, error) {
	if err := r.validate(); err != nil {
		return Placement{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Placement{}, err
	}
	r.DataRegion = region(r.DataRegion)
	key := reservationKey{r.Owner, r.SandboxID, r.OperationID}
	if old, ok := m.reservations[key]; ok {
		if old.request != r {
			return Placement{}, api.ErrConflict
		}
		if old.released {
			return Placement{}, ErrReleased
		}
		if speculative(ctx) && m.nodes[old.placement.NodeID].shedSpeculation() {
			return Placement{}, ErrCapacity
		}
		return old.placement, nil
	}
	nodes := m.nodesLocked()
	if speculative(ctx) {
		eligible := nodes[:0]
		for _, node := range nodes {
			if !node.shedSpeculation() {
				eligible = append(eligible, node)
			}
		}
		nodes = eligible
	}
	n, err := choose(m.cfg, r, nodes, m.now())
	if err != nil {
		return Placement{}, err
	}
	n.Reserved = n.Reserved.add(r.Resources)
	n.Reservations++
	m.nodes[n.ID] = n
	p := Placement{NodeID: n.ID, SandboxID: r.SandboxID, OperationID: r.OperationID, Resources: r.Resources}
	m.reservations[key] = reservation{request: r, placement: p}
	return p, nil
}

func (m *Memory) Release(ctx context.Context, owner api.Scope, sandboxID, operationID string) error {
	if owner.Validate() != nil || !validID(sandboxID) || !validID(operationID) {
		return api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	key := reservationKey{owner, sandboxID, operationID}
	r, ok := m.reservations[key]
	if !ok {
		return ErrNotFound
	}
	if r.released {
		return nil
	}
	n := m.nodes[r.placement.NodeID]
	n.Reserved = n.Reserved.subtract(r.request.Resources)
	n.Reservations--
	m.nodes[n.ID] = n
	r.released = true
	m.reservations[key] = r
	return nil
}

// CanResume admits a locally retained VM against its existing charge. It
// does not consume another slot or assume a heartbeat released an old one.
func (m *Memory) CanResume(ctx context.Context, owner api.Scope, sandboxID, operationID string) (bool, error) {
	if owner.Validate() != nil || !validID(sandboxID) || !validID(operationID) {
		return false, api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	r, ok := m.reservations[reservationKey{owner, sandboxID, operationID}]
	if !ok || r.released {
		return false, nil
	}
	n := m.nodes[r.placement.NodeID]
	if speculative(ctx) && n.shedSpeculation() {
		return false, ErrCapacity
	}
	return region(n.DataRegion) == region(r.request.DataRegion) && n.Healthy(m.now(), m.cfg.HeartbeatTTL) && n.admits(Resources{}), nil
}
