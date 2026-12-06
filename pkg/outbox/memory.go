package outbox

import (
	"bytes"
	"context"
	"sync"
	"time"

	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

// Memory is the single-process development queue. Its event is inserted from
// the memory run store while that store still holds its commit lock.
type Memory struct {
	mu            sync.Mutex
	rows          map[string]*memoryRow
	drillReceipts map[string]memoryDrillReceipt
	nextSweep     time.Time
}

type memoryDrillReceipt struct {
	event   wire.Event
	expires time.Time
}
type memoryRow struct {
	Claim
	state     string
	available time.Time
	expires   time.Time
}

func (m *Memory) Enqueue(endpoint string, e wire.Event) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rows == nil {
		m.rows = make(map[string]*memoryRow)
	}
	if m.rows[e.ID] != nil {
		return
	}
	if _, recorded := m.drillReceipts[e.ID]; recorded {
		return
	}
	if e.TrafficClass == "" {
		e.TrafficClass = traffic.Live
	}
	var expires time.Time
	if e.TrafficClass == traffic.DrillShadow {
		endpoint = ""
		expires = time.Now().Add(24 * time.Hour)
	}
	e.Payload = bytes.Clone(e.Payload)
	m.rows[e.ID] = &memoryRow{Claim: Claim{Event: e, Endpoint: endpoint}, state: Pending, expires: expires}
}

func (m *Memory) Claim(ctx context.Context, count int, lease time.Duration, maxAttempts int) ([]Claim, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := time.Now()
	scope, scoped := traffic.FromContext(ctx)
	restrictDrill := scoped && scope.Class == traffic.DrillShadow
	if !restrictDrill && !now.Before(m.nextSweep) {
		for id, r := range m.drillReceipts {
			if !now.Before(r.expires) {
				delete(m.drillReceipts, id)
			}
		}
		m.nextSweep = now.Add(time.Minute)
	}
	var out []Claim
	for id, r := range m.rows {
		if r.TrafficClass == traffic.Live && defcon.Current() >= defcon.SafeReadonly {
			continue
		}
		if restrictDrill && (r.TrafficClass != traffic.DrillShadow || r.DrillID != scope.DrillID) {
			continue
		}
		if !r.expires.IsZero() && !now.Before(r.expires) {
			delete(m.rows, id)
			continue
		}
		if r.state == DeadLetter || now.Before(r.available) {
			continue
		}
		if r.Attempt-r.deferred >= maxAttempts {
			r.state = DeadLetter
			continue
		}
		r.Attempt++
		r.state = "IN_FLIGHT"
		r.available = now.Add(lease)
		c := r.Claim
		c.Payload = bytes.Clone(c.Payload)
		out = append(out, c)
		if len(out) == count {
			break
		}
	}
	return out, nil
}

func (m *Memory) CaptureDrillWebhook(ctx context.Context, c Claim) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	now := time.Now()
	r := m.rows[c.ID]
	if r == nil || r.Attempt != c.Attempt || r.state != "IN_FLIGHT" || !now.Before(r.available) ||
		r.TrafficClass != traffic.DrillShadow || r.DrillID != c.DrillID || !now.Before(r.expires) {
		return ErrStaleClaim
	}
	if m.drillReceipts == nil {
		m.drillReceipts = make(map[string]memoryDrillReceipt)
	}
	// A receipt is private to this queue and uses the committed event bytes.
	m.drillReceipts[c.ID] = memoryDrillReceipt{event: r.Event, expires: r.expires}
	delete(m.rows, c.ID)
	return nil
}

func (m *Memory) ReadDrillWebhook(ctx context.Context, drillID, eventID string) (wire.Event, bool, error) {
	if !canInspectDrill(ctx, drillID) {
		return wire.Event{}, false, traffic.ErrChaosOnRealUserForbidden
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return wire.Event{}, false, err
	}
	r, ok := m.drillReceipts[eventID]
	if !ok || r.event.DrillID != drillID || !time.Now().Before(r.expires) {
		return wire.Event{}, false, nil
	}
	e := r.event
	e.Payload = bytes.Clone(e.Payload)
	return e, true, nil
}

func (m *Memory) PurgeDrillWebhooks(drillID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !traffic.ValidSyntheticID(drillID) {
		return
	}
	for id, r := range m.rows {
		if r.TrafficClass == traffic.DrillShadow && r.DrillID == drillID {
			delete(m.rows, id)
		}
	}
	for id, r := range m.drillReceipts {
		if r.event.DrillID == drillID {
			delete(m.drillReceipts, id)
		}
	}
}

func (m *Memory) Finish(ctx context.Context, c Claim, o Outcome) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	r := m.rows[c.ID]
	if r == nil || r.Attempt != c.Attempt || r.state != "IN_FLIGHT" || !time.Now().Before(r.available) ||
		o.State == Delivered && r.TrafficClass != traffic.Live {
		return ErrStaleClaim
	}
	if o.State == Delivered {
		delete(m.rows, c.ID)
		return nil
	}
	if o.State == Pending && o.Code == "maintenance_mode" {
		r.deferred++
	}
	r.state = o.State
	r.available = time.Now().Add(o.Delay)
	return nil
}
