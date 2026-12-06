package scheduler

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

func TestSleepTimeConsolidationAdmission(t *testing.T) {
	db, _, sid := fixture(t)
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, `INSERT INTO memories(id,dot_id,scope,content)
		SELECT gen_random_uuid(),dot_id,'USER_GLOBAL','fixture' FROM sessions WHERE id=$1`, sid); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE sessions SET last_activity_at=now()-interval '1 hour' WHERE id=$1", sid); err != nil {
		t.Fatal(err)
	}
	controller, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(controller)
	if err != nil {
		t.Fatal(err)
	}
	defer restore()
	override := func(level defcon.Level) {
		t.Helper()
		if err := controller.Override(ctx, level); err != nil {
			t.Fatal(err)
		}
	}
	var hints atomic.Int32
	p := Pulse{DB: db, MemoryConsolidationInterval: time.Hour, NotifyReady: func(context.Context) error {
		hints.Add(1)
		return nil
	}}
	assertTick := func(p Pulse, wantAdmit, wantThaw int) {
		t.Helper()
		got, err := p.Tick(ctx)
		if err != nil || got.MemoryConsolidations != wantAdmit || got.Thawed != wantThaw {
			t.Fatalf("unexpected tick %+v, %v", got, err)
		}
	}
	assertTick(Pulse{DB: db}, 0, 0)
	override(defcon.CoreSurvival)
	assertTick(p, 0, 0)
	var unconsumed bool
	if err := db.QueryRowContext(ctx, "SELECT memory_consolidation_after IS NULL FROM sessions WHERE id=$1", sid).Scan(&unconsumed); err != nil || !unconsumed {
		t.Fatal("paused admission advanced deadline", err)
	}
	override(defcon.ShedLuxury)
	var admits atomic.Int32
	var replicas sync.WaitGroup
	for range 3 {
		replicas.Add(1)
		go func() {
			defer replicas.Done()
			got, err := p.Tick(ctx)
			if err != nil {
				t.Error(err)
			}
			admits.Add(int32(got.MemoryConsolidations))
		}()
	}
	replicas.Wait()
	if admits.Load() != 1 || hints.Load() != 1 {
		t.Fatalf("replica admissions %d, wake hints %d", admits.Load(), hints.Load())
	}
	var id string
	if err := db.QueryRowContext(ctx, `SELECT id FROM agent_runs WHERE session_id=$1 AND run_kind='MEMORY_WEAVE'
		AND input @> '{"consolidate_memory":true}'`, sid).Scan(&id); err != nil {
		t.Fatal(err)
	}
	runs := store.NewPostgres(db)
	override(defcon.CoreSurvival)
	if run, err := runs.ClaimRun(ctx, "consolidator", time.Minute); err != nil || run != nil {
		t.Fatal("claimed paused consolidation", run, err)
	}
	override(defcon.ShedLuxury)
	claim, err := runs.ClaimRun(ctx, "consolidator", time.Minute)
	if err != nil || claim == nil || claim.ID != id {
		t.Fatal("missing consolidation claim", claim, err)
	}
	if _, err = runs.CommitRunStep(ctx, *claim, store.RunStep{Status: store.RunWaitingTimer, WakeAt: time.Now().Add(-time.Second)}); err != nil {
		t.Fatal(err)
	}
	override(defcon.CoreSurvival)
	assertTick(p, 0, 0)
	override(defcon.Normal)
	assertTick(p, 0, 1)
	resumed, err := runs.ClaimRun(ctx, "consolidator", time.Minute)
	if err != nil || resumed == nil || resumed.ID != id || resumed.LeaseEpoch != claim.LeaseEpoch+1 {
		t.Fatal("missing resumed consolidation", resumed, err)
	}
	if _, err = runs.CommitRunStep(ctx, *resumed, store.RunStep{Status: store.RunCompleted}); err != nil {
		t.Fatal(err)
	}
	assertTick(p, 0, 0)
	if _, err = db.ExecContext(ctx, "UPDATE sessions SET memory_consolidation_after=now()-interval '1 second' WHERE id=$1", sid); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, "UPDATE users SET erasing=true WHERE id=(SELECT d.user_id FROM sessions s JOIN dots d ON d.id=s.dot_id WHERE s.id=$1)", sid); err != nil {
		t.Fatal(err)
	}
	assertTick(p, 0, 0)
}
