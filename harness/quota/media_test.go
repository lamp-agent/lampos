package quota

import (
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMediaReservationAtomicAcrossApps(t *testing.T) {
	testSwarmLedgers(t, func(t *testing.T, db swarmTestLedger) {
		media := db.(MediaLedger)
		ctx := t.Context()
		base := Scope{Tenant: rand.Text(), App: "images", User: "owner", Agent: "a", Run: "r", CreatedAt: time.Now().UTC()}
		limits := Limits{AppDailyMediaUnits: 6, UserDailyMediaUnits: 7, MaxRunMediaUnits: 4}
		var wg sync.WaitGroup
		for range 20 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := media.ReserveMedia(ctx, base, limits, "first", 4); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		if err := media.ReserveMedia(ctx, base, limits, "first", 3); !errors.Is(err, errReceipt) {
			t.Fatal("changed operation", err)
		}
		if err := media.ReserveMedia(ctx, base, limits, "another", 1); !errors.Is(err, ErrQuotaExceeded) {
			t.Fatal("run limit", err)
		}
		second := base
		second.Run = "r2"
		if err := media.ReserveMedia(ctx, second, limits, "second", 3); !errors.Is(err, ErrQuotaExceeded) {
			t.Fatal("app limit", err)
		}
		second.App = "video"
		var admitted atomic.Int32
		for i := range 20 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				s := second
				s.Run = fmt.Sprint(i)
				err := media.ReserveMedia(ctx, s, limits, "more", 1)
				if err == nil {
					admitted.Add(1)
				} else if !errors.Is(err, ErrQuotaExceeded) {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		if admitted.Load() != 3 {
			t.Fatal("user limit across apps", admitted.Load())
		}
		second.User = "another"
		second.Run = "independent"
		if err := media.ReserveMedia(ctx, second, limits, "new", 3); err != nil {
			t.Fatal("second user's budget", err)
		}
		base.Tenant = rand.Text()
		if err := media.ReserveMedia(ctx, base, limits, "first", 4); err != nil {
			t.Fatal("isolated tenant budget", err)
		}
	})
}

func TestMediaRetryAcrossMidnight(t *testing.T) {
	m := NewMemory()
	ctx := t.Context()
	now := time.Date(2027, 1, 1, 23, 59, 0, 0, time.UTC)
	m.now = func() time.Time { return now }
	s := Scope{Tenant: "t", App: "a", Agent: "agent", User: "u", Run: "one", CreatedAt: now}
	l := Limits{UserDailyMediaUnits: 1, MaxRunMediaUnits: 1}
	if err := m.ReserveMedia(ctx, s, l, "first", 1); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute)
	if err := m.ReserveMedia(ctx, s, l, "first", 1); err != nil {
		t.Fatal("replay on following day", err)
	}
	if err := m.ReserveMedia(ctx, s, l, "new", 1); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatal("run survived midnight", err)
	}
	s.Run = "two"
	if err := m.ReserveMedia(ctx, s, l, "new", 1); err != nil {
		t.Fatal("fresh daily bucket", err)
	}
	now = now.Add(retention + time.Hour)
	if err := m.ReserveMedia(ctx, s, l, "new", 1); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatal("expired run resurrected", err)
	}
}
