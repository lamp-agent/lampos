package scheduler

import (
	"testing"

	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

func TestDefconPausesCronWithoutConsumingItsSlot(t *testing.T) {
	db, owner, sid := fixture(t)
	ctx := t.Context()
	s := Store{DB: db}
	tr, err := s.Create(ctx, owner, pulse.Spec{SessionID: sid, AgentID: "dot-default", Kind: pulse.Cron, Cron: "@hourly", Timezone: "UTC", Instruction: "briefing"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, "UPDATE triggers SET next_fire_at=clock_timestamp()-interval '1 second' WHERE id=$1", tr.ID); err != nil {
		t.Fatal(err)
	}
	c, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(c)
	if err != nil {
		t.Fatal(err)
	}
	defer restore()
	for _, level := range []defcon.Level{defcon.CoreSurvival, defcon.SafeReadonly, defcon.Normal} {
		if err = c.Override(ctx, level); err != nil {
			t.Fatal(err)
		}
		stats, err := (Pulse{DB: db}).Tick(ctx)
		var want int
		if level == defcon.Normal {
			want = 1
		}
		if err != nil || stats.Fired != want {
			t.Fatalf("level %d fired %d err %v", level, stats.Fired, err)
		}
	}
}
