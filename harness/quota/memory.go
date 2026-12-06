package quota

import (
	"context"
	"sync"
	"time"
)

type bill struct {
	ticket          Reservation
	actual, prepaid int64
	settled         bool
}
type runAccount struct {
	closed               *closedSwarm
	groups               map[string]string
	allocations          map[string]swarmAllocation
	tokens, steps, tools int64
	expires              time.Time
	bills                map[string]*bill
	mediaUnits           int64
	mediaReceipts        map[string]string
}
type dayAccount struct {
	day  int64
	used map[string]int64
}
type Memory struct {
	mu    sync.Mutex
	runs  map[string]*runAccount
	days  map[string]*dayAccount
	sweep time.Time
	now   func() time.Time
}

func NewMemory() *Memory {
	return &Memory{runs: map[string]*runAccount{}, days: map[string]*dayAccount{}, now: time.Now}
}
func (m *Memory) Reserve(ctx context.Context, s Scope, l Limits, c Charge) (Reservation, error) {
	var none Reservation
	s.CreatedAt = s.CreatedAt.UTC()
	if err := validate(ctx, s, l, c); err != nil {
		return none, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return none, err
	}
	now := m.now()
	day := now.Unix() / 86400
	m.sweepExpired(now, day)
	rk := runKey(s)
	r := m.runs[rk]
	if r == nil || !r.expires.After(now) {
		// A long-suspended run with an expired account cannot acquire a fresh budget.
		if !s.CreatedAt.Add(retention).After(now) {
			return none, budgetError()
		}
		r = &runAccount{bills: map[string]*bill{}}
	}
	if old := r.bills[c.Operation]; old != nil {
		if old.ticket.Charge != c || old.ticket.Scope != s {
			return none, errReceipt
		}
		return old.ticket, nil
	}
	if r.closed != nil {
		return none, budgetError()
	}
	dk := dayKey(s, day)
	d := m.days[dk]
	if d == nil {
		d = &dayAccount{day: day, used: map[string]int64{}}
	}
	f := fields(s)
	held := d.used[credit(s.Run)]
	remaining := min(effective(l.MaxRunTokens)-r.tokens, effective(l.AppDailyTokens)-d.used[f[0]]+held, effective(l.AgentDailyTokens)-d.used[f[1]]+held, effective(l.UserDailyTokens)-d.used[f[2]]+held)
	t := Reservation{Scope: s, Charge: c, Day: day, Output: c.Output}
	if c.Tool {
		if r.tools >= effective(l.MaxRunToolCalls) {
			return none, budgetError()
		}
		r.tools++
	} else {
		t.Output = min(c.Output, remaining-c.Prompt)
		if r.steps >= effective(l.MaxRunSteps) || t.Output < 0 || c.Output > 0 && t.Output == 0 {
			return none, budgetError()
		}
		r.steps++
	}
	n := c.Prompt + t.Output
	prepaid := min(n, held)
	if prepaid > 0 {
		d.used[credit(s.Run)] -= prepaid
	}
	for _, k := range f {
		d.used[k] += n - prepaid
	}
	m.days[dk] = d
	r.tokens += n
	r.expires = now.Add(retention)
	r.bills[c.Operation] = &bill{ticket: t, prepaid: prepaid}
	m.runs[rk] = r
	return t, nil
}

// Called with m.mu held.
func (m *Memory) sweepExpired(now time.Time, day int64) {
	if !m.sweep.After(now) {
		for k, v := range m.days {
			if v.day+3 <= day {
				delete(m.days, k)
			}
		}
		for k, v := range m.runs {
			if !v.expires.After(now) {
				delete(m.runs, k)
			}
		}
		m.sweep = now.Add(time.Minute)
	}
}
func (m *Memory) Settle(ctx context.Context, t Reservation, actual int64) error {
	if err := t.Scope.validateCompartment(ctx); err != nil {
		return err
	}
	if actual < 0 || actual > maximum || t.Charge.Tool {
		return errReceipt
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	r := m.runs[runKey(t.Scope)]
	if r == nil {
		return errReceipt
	}
	b := r.bills[t.Charge.Operation]
	if b == nil || b.ticket != t {
		return errReceipt
	}
	diff := actual - t.Charge.Prompt - t.Output
	if b.settled {
		if b.actual != actual {
			return errReceipt
		}
	} else {
		d := m.days[dayKey(t.Scope, t.Day)]
		// A cancellation may settle a child while a physical provider call is
		// still returning its usage. Its final delta belongs to the same lineage.
		source := t.Scope.Agent
		for account := r; account != nil; {
			account.tokens += diff
			link := account.closed
			if link == nil {
				break
			}
			if d != nil && link.day == t.Day && link.sourceAgent != source {
				d.used["agent:"+hash(link.sourceAgent)] += diff
			}
			source = link.sourceAgent
			account = m.runs[link.parentKey]
		}
		if d != nil {
			dayDiff := diff
			if held, ok := d.used[credit(t.Scope.Run)]; ok {
				// Charge the actual usage against prepaid credit first.
				change := max(b.prepaid-actual, 0) - min(max(diff, 0), held)
				d.used[credit(t.Scope.Run)] += change
				dayDiff += change
			}
			for _, k := range fields(t.Scope) {
				d.used[k] += dayDiff
			}
		}
		b.settled, b.actual = true, actual
	}
	if diff > 0 {
		return budgetError()
	}
	return nil
}
