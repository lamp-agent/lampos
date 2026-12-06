// Package defcon publishes a replica-local, lock-free view of platform degradation.
package defcon

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lamp-agent/lampos/api/traffic"
)

type Level uint32

const (
	Normal Level = iota
	ShedLuxury
	CoreSurvival
	SafeReadonly
)

type Config struct {
	Enabled        bool          `yaml:"enabled"`
	EscalateAfter  int           `yaml:"escalate_after"`
	Cooldown       time.Duration `yaml:"cooldown"`
	Interval       time.Duration `yaml:"sample_interval"`
	SlowFirstToken time.Duration `yaml:"slow_first_token"`
}

func (c Config) Normalized() (Config, error) {
	if c.EscalateAfter == 0 {
		c.EscalateAfter = 2
	}
	if c.Cooldown == 0 {
		c.Cooldown = time.Minute
	}
	if c.Interval == 0 {
		c.Interval = 2 * time.Second
	}
	if c.SlowFirstToken == 0 {
		c.SlowFirstToken = 3 * time.Second
	}
	if c.EscalateAfter < 1 || c.EscalateAfter > 60 || c.Cooldown < time.Millisecond || c.Cooldown > 24*time.Hour || c.Interval < 50*time.Millisecond || c.Interval > time.Minute || c.SlowFirstToken <= 0 || c.SlowFirstToken > time.Minute {
		return c, errors.New("invalid DEFCON sampling configuration")
	}
	return c, nil
}

// Snapshot is immutable once published. Revision orders cluster transitions.
// Unavailable is a local safety fence while the authoritative store is unreachable.
type Snapshot struct {
	Level       Level  `json:"level"`
	Automatic   Level  `json:"automatic_level"`
	Manual      bool   `json:"manual"`
	Revision    uint64 `json:"revision"`
	Unavailable bool   `json:"control_unavailable,omitempty"`
}

type Sample struct{ Pressure, Brownout, Critical bool }

func (s Sample) level() Level {
	switch {
	case s.Critical:
		return SafeReadonly
	case s.Brownout:
		return CoreSurvival
	case s.Pressure:
		return ShedLuxury
	default:
		return Normal
	}
}

type Action string

const (
	Vote   Action = "observe"
	Manual Action = "operator"
	Auto   Action = "automatic"
)

// Backend atomically updates the authoritative state and reports whether this
// caller committed a transition. Remote votes are aggregated by replica identity.
type Backend interface {
	Read(context.Context) (Snapshot, error)
	Apply(context.Context, Action, Level) (Snapshot, bool, error)
}

type Audit func(context.Context, Snapshot, Action)
type Controller struct {
	mu        sync.Mutex
	view      atomic.Pointer[Snapshot]
	backend   Backend
	cfg       Config
	audit     Audit
	streak    [4]int
	confirmed Snapshot
	recovery  time.Time
	// A sample collects the worst signal within a measurement interval.
	signals atomic.Uint32
}

func New(cfg Config, audit Audit) (*Controller, error) {
	cfg, err := cfg.Normalized()
	if err != nil {
		return nil, err
	}
	c := &Controller{cfg: cfg, audit: audit}
	c.view.Store(&Snapshot{})
	return c, nil
}
func (c *Controller) Current() Level     { return c.view.Load().Level }
func (c *Controller) Snapshot() Snapshot { return *c.view.Load() }

var installed atomic.Pointer[Controller]

func Current() Level {
	if c := installed.Load(); c != nil {
		return c.Current()
	}
	return Normal
}
func Process() *Controller { return installed.Load() }

// Install binds a single host lifecycle. A drill can use its own uninstalled controller.
func Install(c *Controller) (func(), error) {
	if c == nil || !installed.CompareAndSwap(nil, c) {
		return nil, errors.New("DEFCON already installed")
	}
	return func() { installed.CompareAndSwap(c, nil) }, nil
}

func (c *Controller) Connect(ctx context.Context, b Backend) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.backend = b
	return c.refresh(ctx)
}
func (c *Controller) Refresh(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.refresh(ctx)
}
func (c *Controller) refresh(ctx context.Context) error {
	if c.backend == nil {
		return nil
	}
	s, err := c.backend.Read(ctx)
	return c.publish(ctx, s, false, Vote, err)
}
func (c *Controller) publish(ctx context.Context, s Snapshot, changed bool, a Action, err error) error {
	if err == nil && (s.Revision < c.confirmed.Revision || s.Revision == c.confirmed.Revision && s != c.confirmed) {
		err = errors.New("stale DEFCON control state")
	}
	if err != nil {
		old := c.Snapshot()
		if !old.Unavailable {
			old.Unavailable = true
			old.Level = SafeReadonly
			c.view.Store(&old)
			if c.audit != nil {
				c.audit(ctx, old, "control_unavailable")
			}
		}
		return err
	}
	previous := c.Snapshot()
	c.confirmed = s
	c.view.Store(&s)
	if c.audit != nil {
		if changed {
			c.audit(ctx, s, a)
		} else if previous.Unavailable || previous.Revision != s.Revision {
			c.audit(ctx, s, "synchronized")
		}
	}
	return nil
}

func (c *Controller) shadowOnServingControl(ctx context.Context) bool {
	scoped, ok := traffic.FromContext(ctx)
	return ok && scoped.Class == traffic.DrillShadow && c == installed.Load()
}
func (c *Controller) change(ctx context.Context, at time.Time, a Action, value Level) error {
	if c.backend != nil {
		next, changed, err := c.backend.Apply(ctx, a, value)
		return c.publish(ctx, next, changed, a, err)
	}
	s := c.Snapshot()
	switch a {
	case Vote:
		if value >= s.Automatic {
			s.Automatic = value
			c.recovery = time.Time{}
		} else if c.recovery.IsZero() || at.Before(c.recovery) {
			c.recovery = at
		} else if at.Sub(c.recovery) >= c.cfg.Cooldown {
			s.Automatic--
			c.recovery = at
		}
		if !s.Manual {
			s.Level = s.Automatic
		}
	case Manual:
		s.Manual = true
		s.Level = value
	case Auto:
		s.Manual = false
		s.Level = s.Automatic
	}
	changed := s != c.Snapshot()
	if changed {
		s.Revision++
	}
	return c.publish(ctx, s, changed, a, nil)
}
func (c *Controller) Override(ctx context.Context, level Level) error {
	if c.shadowOnServingControl(ctx) {
		return traffic.ErrChaosOnRealUserForbidden
	}
	if level > SafeReadonly {
		return errors.New("invalid DEFCON level")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.change(ctx, time.Time{}, Manual, level)
}
func (c *Controller) ResumeAuto(ctx context.Context) error {
	if c.shadowOnServingControl(ctx) {
		return traffic.ErrChaosOnRealUserForbidden
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.change(ctx, time.Time{}, Auto, Normal)
}
func (c *Controller) Observe(ctx context.Context, at time.Time, s Sample) error {
	if c.shadowOnServingControl(ctx) {
		return traffic.ErrChaosOnRealUserForbidden
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	level := Normal
	observed := s.level()
	for tier := ShedLuxury; tier <= SafeReadonly; tier++ {
		if observed < tier {
			c.streak[tier] = 0
			continue
		}
		if c.streak[tier] < c.cfg.EscalateAfter {
			c.streak[tier]++
		}
		if c.streak[tier] == c.cfg.EscalateAfter || tier == SafeReadonly {
			level = tier
		}
	}
	// Escalation requires sustained samples. During recovery even one
	// recurrence of the current severity restarts the cooldown for that tier.
	return c.change(ctx, at, Vote, max(level, min(observed, c.confirmed.Automatic)))
}

func Report(ctx context.Context, s Sample) {
	c := installed.Load()
	if c == nil {
		return
	}
	if scoped, ok := traffic.FromContext(ctx); ok && scoped.Class == traffic.DrillShadow {
		return
	}
	c.report(s.level())
}
func ReportFirstToken(ctx context.Context, latency time.Duration) {
	if c := installed.Load(); c != nil && latency >= c.cfg.SlowFirstToken {
		Report(ctx, Sample{Pressure: true})
	}
}
func (c *Controller) report(level Level) {
	for {
		v := c.signals.Load()
		if uint32(level) <= v || c.signals.CompareAndSwap(v, uint32(level)) {
			return
		}
	}
}
func (c *Controller) SampleWindow() Sample {
	v := Level(c.signals.Swap(0))
	return Sample{Pressure: v == ShedLuxury, Brownout: v == CoreSurvival, Critical: v == SafeReadonly}
}
