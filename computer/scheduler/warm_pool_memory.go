package scheduler

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
)

type memorySlot struct {
	poolSlot
	fleet, operation string
	owner            api.Scope
	notBefore        time.Time
}

func (m *Memory) poolPolicy(ctx context.Context, c PoolConfig) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	want := c.digest()
	if old, ok := m.poolPolicies[c.Fleet]; ok && old != want {
		return api.ErrConflict
	}
	m.poolPolicies[c.Fleet] = want
	if m.poolLive[c.Fleet] == nil {
		m.poolLive[c.Fleet] = make(map[string]struct{})
	}
	return nil
}

func (m *Memory) planSlot(ctx context.Context, c PoolConfig, id string) (poolSlot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.poolPolicy(ctx, c); err != nil {
		return poolSlot{}, err
	}
	now := m.now()
	var selected memorySlot
	var total, standby int
	for id := range m.poolLive[c.Fleet] {
		s := m.poolSlots[id]
		total++
		n := m.nodes[s.node]
		if s.state == leased && !s.notBefore.After(now) || s.state == ready && (!n.Healthy(now, m.cfg.HeartbeatTTL) || !n.admits(Resources{})) {
			s.state, s.notBefore = retiring, now
			m.poolSlots[s.id] = s
		}
		if s.state == building || s.state == ready {
			standby++
		}
		if (s.state == building || s.state == retiring) && !s.notBefore.After(now) && (selected.id == "" || s.notBefore.Before(selected.notBefore) || s.notBefore.Equal(selected.notBefore) && s.id < selected.id) {
			selected = s
		}
	}
	if selected.id == "" {
		if standby >= c.TargetReady || total >= c.MaxWorkers {
			return poolSlot{}, nil
		}
		selected = memorySlot{poolSlot: poolSlot{id: id, state: building}, fleet: c.Fleet}
		m.poolLive[c.Fleet][id] = struct{}{}
	}
	selected.generation++
	selected.notBefore = now.Add(actionVisibility)
	m.poolSlots[selected.id] = selected
	return selected.poolSlot, nil
}

func (m *Memory) recordSlot(ctx context.Context, c PoolConfig, s poolSlot, state, node string, delay time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	curr := m.poolSlots[s.id]
	if curr.fleet != c.Fleet || curr.generation != s.generation || curr.state != s.state {
		return api.ErrConflict
	}
	curr.state, curr.node, curr.notBefore = state, node, m.now().Add(delay)
	m.poolSlots[s.id] = curr
	if state == released {
		delete(m.poolLive[c.Fleet], s.id)
	}
	return nil
}

func (m *Memory) claimWorker(ctx context.Context, c PoolConfig, owner api.Scope, op string) (Worker, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.poolPolicy(ctx, c); err != nil {
		return Worker{}, err
	}
	now := m.now()
	var selected memorySlot
	key := reservationKey{owner, c.Fleet, op}
	if id, ok := m.poolClaims[key]; ok {
		s := m.poolSlots[id]
		if s.state != leased || !s.notBefore.After(now) {
			return Worker{}, ErrReleased
		}
		return Worker{s.id, s.node, op, true}, nil
	}
	for id := range m.poolLive[c.Fleet] {
		s := m.poolSlots[id]
		n := m.nodes[s.node]
		if s.state == ready && n.Healthy(now, m.cfg.HeartbeatTTL) && n.admits(Resources{}) && (selected.id == "" || s.id < selected.id) {
			selected = s
		}
	}
	if selected.id == "" {
		return Worker{}, ErrCapacity
	}
	selected.state, selected.owner, selected.operation, selected.notBefore = leased, owner, op, now.Add(c.LeaseTTL)
	m.poolSlots[selected.id] = selected
	m.poolClaims[key] = selected.id
	return Worker{selected.id, selected.node, op, false}, nil
}

func (m *Memory) retireWorker(ctx context.Context, c PoolConfig, owner api.Scope, op string, claimFor time.Duration) (poolSlot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.poolPolicy(ctx, c); err != nil {
		return poolSlot{}, err
	}
	if id, ok := m.poolClaims[reservationKey{owner, c.Fleet, op}]; ok {
		s := m.poolSlots[id]
		if s.state == retiring || s.state == released {
			return poolSlot{}, nil
		}
		if s.state != leased {
			return poolSlot{}, api.ErrConflict
		}
		s.state, s.notBefore = retiring, m.now().Add(claimFor)
		s.generation++
		m.poolSlots[s.id] = s
		return s.poolSlot, nil
	}
	return poolSlot{}, ErrNotFound
}

func (m *Memory) renewWorker(ctx context.Context, c PoolConfig, owner api.Scope, op, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.poolPolicy(ctx, c); err != nil {
		return err
	}
	if m.poolClaims[reservationKey{owner, c.Fleet, op}] != id {
		return ErrNotFound
	}
	s := m.poolSlots[id]
	now := m.now()
	if s.state != leased || !s.notBefore.After(now) {
		return ErrReleased
	}
	s.notBefore = now.Add(c.LeaseTTL)
	m.poolSlots[id] = s
	return nil
}

func (m *Memory) ownerWorkers(ctx context.Context, c PoolConfig, o api.Scope) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var ops []string
	for key, id := range m.poolClaims {
		if key.owner == o && key.sandbox == c.Fleet && m.poolSlots[id].state != released {
			ops = append(ops, key.operation)
		}
	}
	return ops, ctx.Err()
}
