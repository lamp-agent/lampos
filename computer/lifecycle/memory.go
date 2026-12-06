package lifecycle

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"golang.org/x/sync/semaphore"
)

const sharedSlots = 1 << 30

type Memory struct {
	mu            sync.Mutex
	rows          map[api.Scope]Record
	resetReceipts map[api.Scope]map[string]bool
	locks         map[api.Scope]*memoryLock
	refs          map[api.Scope]map[string]time.Time
	now           func() time.Time
}
type memoryLock struct {
	*semaphore.Weighted
	users  int
	shared int
}

func NewMemory() *Memory {
	return &Memory{rows: map[api.Scope]Record{}, locks: map[api.Scope]*memoryLock{}, refs: map[api.Scope]map[string]time.Time{}, resetReceipts: map[api.Scope]map[string]bool{}, now: time.Now}
}

func (m *Memory) runCountLocked(o api.Scope) int {
	refs := m.refs[o]
	now := m.now()
	for id, expires := range refs {
		if !expires.After(now) {
			delete(refs, id)
		}
	}
	if len(refs) == 0 {
		delete(m.refs, o)
	}
	return len(refs)
}

func (m *Memory) RunLease(ctx context.Context, o api.Scope, action string, q wire.SandboxLeaseRequest, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	m.runCountLocked(o)
	id := q.VisitID()
	r := m.rows[o]
	refs := m.refs[o]
	_, exists := refs[id]
	switch action {
	case wire.LeaseAcquire:
		if r.Tier != Hot || r.Phase != "" {
			return api.ErrConflict
		}
		if refs == nil {
			refs = make(map[string]time.Time)
			m.refs[o] = refs
		}
	case wire.LeaseRenew:
		if !exists {
			return api.ErrConflict
		}
	case wire.LeaseRelease:
		if !exists {
			return nil
		}
		delete(refs, id)
		if len(refs) == 0 {
			delete(m.refs, o)
		}
	default:
		return api.ErrInvalid
	}
	if action != wire.LeaseRelease {
		refs[id] = m.now().Add(wire.SandboxLeaseTTL)
	}
	if r.LastActivity.Before(at) {
		r.LastActivity = at
	}
	r.clearSpeculation()
	m.rows[o] = r
	return nil
}

func copyRecord(r Record) Record {
	if r.Snapshot != nil {
		v := *r.Snapshot
		r.Snapshot = &v
	}
	r.Retired = append([]Instance(nil), r.Retired...)
	r.Releases = append([]string(nil), r.Releases...)
	return r
}

type memorySession struct {
	m      *Memory
	owner  api.Scope
	access Access
}

func (m *Memory) Read(ctx context.Context, o api.Scope) (Record, error) {
	if err := o.Validate(); err != nil {
		return Record{}, err
	}
	return (memorySession{m, o, Shared}).Load(ctx)
}

func (m *Memory) WithSandbox(ctx context.Context, o api.Scope, a Access, fn func(context.Context, Session) error) error {
	if err := o.Validate(); err != nil {
		return err
	}
	if a > TryExclusive || fn == nil {
		return api.ErrInvalid
	}
	m.mu.Lock()
	lock := m.locks[o]
	if lock == nil {
		lock = &memoryLock{Weighted: semaphore.NewWeighted(sharedSlots)}
		m.locks[o] = lock
	}
	lock.users++
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		lock.users--
		if lock.users == 0 {
			delete(m.locks, o)
		}
	}()
	weight := int64(sharedSlots)
	if a == Shared {
		weight = 1
	}
	for {
		if a == TryExclusive {
			if !lock.TryAcquire(weight) {
				return ErrBusy
			}
		} else if err := lock.Acquire(ctx, weight); err != nil {
			return err
		}
		m.mu.Lock()
		if a == Shared || m.runCountLocked(o) == 0 {
			if a == Shared {
				lock.shared++
			}
			m.mu.Unlock()
			break
		}
		m.mu.Unlock()
		lock.Release(weight)
		if a == TryExclusive {
			return ErrBusy
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
	defer func() {
		if a == Shared {
			m.mu.Lock()
			lock.shared--
			m.mu.Unlock()
		}
		lock.Release(weight)
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn(ctx, memorySession{m, o, a})
}
func (s memorySession) Load(ctx context.Context) (Record, error) {
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Record{}, err
	}
	r, ok := s.m.rows[s.owner]
	if !ok {
		return Record{}, ErrNotFound
	}
	r.ActiveLeaseCount = s.m.runCountLocked(s.owner)
	if l := s.m.locks[s.owner]; l != nil {
		r.ActiveLeaseCount += l.shared
	}
	r.restorePhase()
	return copyRecord(r), nil
}
func (s memorySession) Save(ctx context.Context, r Record) error {
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	return s.saveLocked(ctx, r)
}

func (s memorySession) saveLocked(ctx context.Context, r Record) error {
	if r.Owner != s.owner || s.access == Shared {
		return api.ErrForbidden
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	prior := s.m.rows[s.owner]
	if prior.LastActivity.After(r.LastActivity) {
		r.LastActivity = prior.LastActivity
	}
	r.ActiveLeaseCount = 0
	r.scheduleHold()
	s.m.rows[s.owner] = copyRecord(r)
	return nil
}
func (s memorySession) Touch(ctx context.Context, at time.Time) error {
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	r, ok := s.m.rows[s.owner]
	if !ok {
		return ErrNotFound
	}
	if at.After(r.LastActivity) {
		r.LastActivity = at
	}
	r.clearSpeculation()
	s.m.rows[s.owner] = r
	return nil
}
func (m *Memory) Candidates(ctx context.Context, now, hotBefore, warmBefore time.Time, limit int) ([]api.Scope, error) {
	if limit < 1 || limit > 4096 {
		return nil, api.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var rows []Record
	for _, r := range m.rows {
		if m.locks[r.Owner] != nil || m.runCountLocked(r.Owner) > 0 {
			continue
		}
		if r.NextCheck.After(now) {
			continue
		}
		if r.PendingReset != "" || r.Phase != "" || !r.SpeculativeUntil.IsZero() || len(r.Retired) > 0 || len(r.Releases) > 0 || (r.Tier == Hot && !r.LastActivity.After(hotBefore)) || (r.Tier == Warm && !r.WarmAt.After(warmBefore)) {
			rows = append(rows, r)
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].NextCheck.Equal(rows[j].NextCheck) {
			return rows[i].SandboxID < rows[j].SandboxID
		}
		return rows[i].NextCheck.Before(rows[j].NextCheck)
	})
	var owners []api.Scope
	for _, r := range rows[:min(len(rows), limit)] {
		owners = append(owners, r.Owner)
	}
	return owners, nil
}

func (m *Memory) WarmOnNode(ctx context.Context, node string, now time.Time, limit int) ([]api.Scope, error) {
	if limit < 1 || limit > 4096 || node == "" {
		return nil, api.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var rows []Record
	for _, r := range m.rows {
		if r.Tier == Warm && r.Phase == "" && r.Current.NodeID == node && !r.NextCheck.After(now) && m.locks[r.Owner] == nil && m.runCountLocked(r.Owner) == 0 {
			rows = append(rows, r)
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].WarmAt.Equal(rows[j].WarmAt) {
			return rows[i].SandboxID < rows[j].SandboxID
		}
		return rows[i].WarmAt.Before(rows[j].WarmAt)
	})
	owners := make([]api.Scope, 0, min(limit, len(rows)))
	for _, r := range rows[:min(limit, len(rows))] {
		owners = append(owners, r.Owner)
	}
	return owners, nil
}
