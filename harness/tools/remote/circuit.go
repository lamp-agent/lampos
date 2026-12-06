package remote

import (
	"sync"
	"time"
)

type health uint8

const (
	ignored health = iota
	healthy
	failed
)

// The generation identifies calls admitted before an open/half-open transition.
// A late success from an older generation cannot close a newly opened circuit.
type circuit struct {
	mu         sync.Mutex
	generation uint64
	openUntil  time.Time
	probing    bool
	failures   []time.Time
}

func (c *circuit) admit(now time.Time) (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.openUntil.IsZero() {
		if c.probing || now.Before(c.openUntil) {
			return 0, ErrCircuitOpen
		}
		c.probing = true
	}
	return c.generation, nil
}

func (c *circuit) finish(gen uint64, now time.Time, cfg Config, h health) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if gen != c.generation {
		return
	}
	if c.probing {
		c.probing = false
		// An unexecuted or canceled probe leaves the next probe eligible.
		if h == ignored {
			return
		}
		c.generation++
		c.failures = nil
		c.openUntil = time.Time{}
		if h == failed {
			c.openUntil = now.Add(cfg.Cooldown)
		}
		return
	}
	switch h {
	case healthy:
		c.failures = c.failures[:0]
	case failed:
		cut := now.Add(-cfg.FailureWindow)
		i := 0
		for i < len(c.failures) && c.failures[i].Before(cut) {
			i++
		}
		c.failures = append(c.failures[i:], now)
		if len(c.failures) >= cfg.FailureThreshold {
			c.openUntil = now.Add(cfg.Cooldown)
			c.generation++
			c.failures = nil
		}
	}
}
