package speculative

import (
	"context"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

const Debounce = 350 * time.Millisecond
const maxOwners = 16384

// Limiter retains no draft, token, session ID or client time. Its live set is
// bounded even if a tenant cycles through a large number of identities.
type Limiter struct {
	mu     sync.Mutex
	recent map[api.Scope]time.Time
	sweep  time.Time
}

func (l *Limiter) Admit(owner api.Scope) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if now.Before(l.recent[owner]) {
		return false
	}
	if l.recent == nil {
		l.recent = make(map[api.Scope]time.Time)
	}
	if !now.Before(l.sweep) {
		for key, until := range l.recent {
			if !now.Before(until) {
				delete(l.recent, key)
			}
		}
		l.sweep = now.Add(Debounce)
	}
	if len(l.recent) >= maxOwners {
		return false
	}
	l.recent[owner] = now.Add(Debounce)
	return true
}

type Stage struct {
	Name string
	Run  func(context.Context) (bool, error)
}

// Coordinator has no queue. Give each stage its own slots so a long cold
// boot cannot prevent later drafts from refreshing memory or the window.
type Coordinator struct {
	mu     sync.Mutex
	ctx    context.Context
	cancel context.CancelFunc
	active map[string]map[api.Scope]bool
	closed bool
	wg     sync.WaitGroup
}

func (c *Coordinator) Start(parent context.Context, owner api.Scope, allow func() bool, stages ...Stage) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || parent.Err() != nil || !allow() {
		return false
	}
	if c.ctx == nil {
		c.ctx, c.cancel = context.WithCancel(context.Background())
		c.active = make(map[string]map[api.Scope]bool)
	}
	started := false
	var skipped []string
	for _, stage := range stages {
		slots := c.active[stage.Name]
		if stage.Run == nil || slots[owner] || len(slots) >= 16 {
			skipped = append(skipped, stage.Name)
			continue
		}
		if slots == nil {
			slots = make(map[api.Scope]bool)
			c.active[stage.Name] = slots
		}
		slots[owner] = true
		started = true
		c.wg.Add(1)
		go c.run(telemetry.Carry(c.ctx, parent), owner, stage, allow)
	}
	if started {
		for _, name := range skipped {
			telemetry.RecordPrewarm(parent, name, "shed")
		}
	}
	return started
}

func (c *Coordinator) run(ctx context.Context, owner api.Scope, stage Stage, allow func() bool) {
	defer c.wg.Done()
	defer func() {
		c.mu.Lock()
		delete(c.active[stage.Name], owner)
		c.mu.Unlock()
	}()
	if ctx.Err() != nil || !allow() {
		telemetry.RecordPrewarm(ctx, stage.Name, "shed")
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	task, span := telemetry.StartPrewarm(ctx, stage.Name)
	hit, err := stage.Run(task)
	outcome := "miss"
	if err == nil && hit {
		outcome = "hit"
	} else if err == nil && stage.Name == "computer" {
		outcome = "shed"
	}
	telemetry.RecordPrewarm(task, stage.Name, outcome)
	telemetry.End(span, err)
}

func (c *Coordinator) Close() {
	c.mu.Lock()
	c.closed = true
	if c.cancel != nil {
		c.cancel()
	}
	c.mu.Unlock()
	c.wg.Wait()
}
