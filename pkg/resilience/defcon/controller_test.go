package defcon

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api/traffic"
)

func TestAutomaticLevelsAndOverride(t *testing.T) {
	ctx := t.Context()
	var events []Snapshot
	c, err := New(Config{EscalateAfter: 2, Cooldown: time.Minute}, func(_ context.Context, s Snapshot, _ Action) { events = append(events, s) })
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(10000, 0)
	see := func(s Sample, elapsed time.Duration, want Level) {
		t.Helper()
		at = at.Add(elapsed)
		if err := c.Observe(ctx, at, s); err != nil || c.Current() != want {
			t.Fatalf("observation got %+v %v want %v", c.Snapshot(), err, want)
		}
	}
	see(Sample{Pressure: true}, time.Second, Normal)
	see(Sample{Brownout: true}, time.Second, ShedLuxury)
	see(Sample{Brownout: true}, time.Second, CoreSurvival)
	see(Sample{}, time.Second, CoreSurvival)
	see(Sample{Brownout: true}, time.Second, CoreSurvival)
	see(Sample{Critical: true}, time.Second, SafeReadonly)
	see(Sample{}, time.Second, SafeReadonly)
	see(Sample{}, 59*time.Second, SafeReadonly)
	see(Sample{}, time.Second, CoreSurvival)
	if err = c.Override(ctx, SafeReadonly); err != nil {
		t.Fatal(err)
	}
	see(Sample{}, time.Minute, SafeReadonly)
	see(Sample{}, time.Minute, SafeReadonly)
	if err = c.ResumeAuto(ctx); err != nil || c.Current() != Normal {
		t.Fatal(c.Snapshot(), err)
	}
	if len(events) != 8 {
		t.Fatal("unexpected transition audit", events)
	}
	for i, s := range events {
		if s.Revision != uint64(i+1) {
			t.Fatal(events)
		}
	}
}
func TestSignalsIgnoreShadow(t *testing.T) {
	c, _ := New(Config{}, nil)
	stop, err := Install(c)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	scope, err := traffic.ForOwner("app.drill_sample", "drill_user")
	if err != nil {
		t.Fatal(err)
	}
	shadow, err := traffic.WithContext(t.Context(), scope)
	if err != nil {
		t.Fatal(err)
	}
	Report(shadow, Sample{Critical: true})
	if c.Override(shadow, SafeReadonly) == nil || c.Observe(shadow, time.Now(), Sample{Critical: true}) == nil || c.Current() != Normal {
		t.Fatal("drill accessed serving control")
	}
	if s := c.SampleWindow(); s != (Sample{}) {
		t.Fatal(s)
	}
	Report(t.Context(), Sample{Brownout: true})
	if !c.SampleWindow().Brownout {
		t.Fatal("missing live signal")
	}
}

func TestRecoveryRequiresContinuousImprovement(t *testing.T) {
	c, _ := New(Config{EscalateAfter: 2, Cooldown: time.Minute}, nil)
	at := time.Unix(10000, 0)
	for _, sample := range []Sample{{Brownout: true}, {Brownout: true}, {}, {Brownout: true}, {}} {
		if err := c.Observe(t.Context(), at, sample); err != nil {
			t.Fatal(err)
		}
		at = at.Add(time.Minute)
	}
	if c.Current() != CoreSurvival {
		t.Fatal("a recurring brownout must restart the recovery interval", c.Snapshot())
	}
}

type badBackend struct {
	state Snapshot
	err   error
}

func (b *badBackend) Read(context.Context) (Snapshot, error) { return b.state, b.err }
func (b *badBackend) Apply(context.Context, Action, Level) (Snapshot, bool, error) {
	return b.state, false, b.err
}
func TestFailClosedAtLossOrStaleRevision(t *testing.T) {
	c, _ := New(Config{}, nil)
	backend := &badBackend{state: Snapshot{Level: ShedLuxury, Revision: 3}}
	if err := c.Connect(t.Context(), backend); err != nil {
		t.Fatal(err)
	}
	backend.err = errors.New("disconnected")
	if c.Refresh(t.Context()) == nil || c.Current() != SafeReadonly {
		t.Fatal(c.Snapshot())
	}
	backend.err = nil
	backend.state = Snapshot{Revision: 2}
	if c.Refresh(t.Context()) == nil || c.Current() != SafeReadonly {
		t.Fatal(c.Snapshot())
	}
	backend.state = Snapshot{Level: ShedLuxury, Revision: 3}
	if err := c.Refresh(t.Context()); err != nil || c.Current() != ShedLuxury {
		t.Fatal(c.Snapshot(), err)
	}
}

var benchmarkLevel Level

func BenchmarkCurrent(b *testing.B) {
	c, _ := New(Config{}, nil)
	stop, err := Install(c)
	if err != nil {
		b.Fatal(err)
	}
	defer stop()
	b.ReportAllocs()
	for b.Loop() {
		benchmarkLevel = Current()
	}
}
