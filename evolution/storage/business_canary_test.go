package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/scheduler"
)

type businessFixture struct {
	db      *sql.DB
	storage *Postgres
	a       fundedAgent
	owner   api.Scope
	actor   api.Participant
	submit  func(api.Scope, string, string, int) store.IngressReceipt
	create  func(string, bool) api.Scope
	room    func(string) string
	tick    func()
	exec    func(string, ...any)
}

func newBusinessFixture(t *testing.T) businessFixture {
	t.Helper()
	return newBusinessFixtureWithTools(t, []api.RemoteToolSpec{})
}

func newBusinessFixtureWithTools(t *testing.T, tools []api.RemoteToolSpec) businessFixture {
	t.Helper()
	ctx, db := t.Context(), privateDatabase(t)
	s, a := NewPostgres(db), seedAgentWithTools(t, db, tools)
	repo := store.NewPostgres(db)
	catalog := repo.AgentRegistry()
	policy := wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt}, CanaryTrafficPct: 50, MinCanaryRuns: 1, MaxTokenGrowthPct: 1000, MaxLatencyGrowthPct: 1000, SignalThreshold: 1}
	if _, err := s.ConfigurePolicy(ctx, a.scope, a.agent, policy); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PublishAgentSuite(ctx, a.scope, a.agent, suiteInput()); err != nil {
		t.Fatal(err)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	create := func(app string, enabled bool) api.Scope {
		t.Helper()
		exec(`INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status,developer_managed,
			developer_user_id,developer_agent_id,developer_canary_enabled)
			VALUES($1,$1,sha256(convert_to($1,'UTF8')),jsonb_build_array($2::text),'ACTIVE',true,$3,$2,$4)`,
			app, a.agent, a.user, enabled)
		owner := api.Scope{TenantID: "app." + app, UserID: "member"}
		if _, _, err := repo.EnsureDot(ctx, owner); err != nil {
			t.Fatal(err)
		}
		if _, err := catalog.EnsureInstalled(ctx, owner, a.agent); err != nil {
			t.Fatal(err)
		}
		return owner
	}
	business := create("business", true)
	actor := api.Participant{ActorID: "buyer", ActorType: "HUMAN", DisplayName: "Member"}
	submit := func(owner api.Scope, room, mid string, v int) store.IngressReceipt {
		t.Helper()
		app := owner.TenantID[len("app."):]
		receipt, err := repo.Ingress(ctx, store.ExternalMessage{
			Owner: owner, AgentID: a.agent, AppID: app, UpsertSession: true, ExternalSessionKey: room,
			ExternalMessageID: mid, Participant: actor, ExpectedVersion: v, Text: "Confidential customer data",
		})
		if err != nil {
			t.Fatal(err)
		}
		snap, err := catalog.ResolveSession(ctx, owner, a.agent, receipt.SessionID, v)
		if err != nil || snap.Version.Version != v {
			t.Fatalf("wrong registry version for %s: %d, %v", room, snap.Version.Version, err)
		}
		claim, err := repo.ClaimRun(ctx, "runtime", time.Minute)
		if err != nil || claim == nil || claim.ID != receipt.RunID {
			t.Fatalf("claim %v, %v", claim, err)
		}
		if _, err = repo.CommitRunStep(ctx, *claim, store.RunStep{Status: store.RunCompleted,
			Checkpoint: json.RawMessage(fmt.Sprintf(`{"agent_version":%d,"ModelStep":1}`, v))}); err != nil {
			t.Fatal(err)
		}
		return receipt
	}
	room := func(app string) string {
		t.Helper()
		for i := range 128 {
			key := fmt.Sprintf("new-%s-%d", app, i)
			if registry.CanaryBucket(business.UserID, store.ExternalSessionID(app, a.agent, key)) < policy.CanaryTrafficPct {
				return key
			}
		}
		t.Fatal("no candidate room")
		return ""
	}
	tick := func() {
		t.Helper()
		if _, err := (scheduler.Pulse{DB: db}).Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	return businessFixture{db: db, storage: s, a: a, owner: business, actor: actor, create: create, room: room, submit: submit, tick: tick, exec: exec}
}

func TestBusinessCanaryBoundRoomsAndRevocation(t *testing.T) {
	f := newBusinessFixture(t)
	ctx, db, s, a := t.Context(), f.db, f.storage, f.a
	repo := store.NewPostgres(db)
	catalog := repo.AgentRegistry()
	create, submit, tick, exec, room := f.create, f.submit, f.tick, f.exec, f.room
	actor, business, ordinary := f.actor, f.owner, create("ordinary", false)
	// This old room has no assignment until the first eligible canary turn.
	submit(business, "old", "early", 1)
	start := func(version int) wire.Campaign {
		t.Helper()
		c := pendingCohortFixture(t, db, s, a, version, fmt.Sprintf("case-%d", version))
		// Isolate assignment and the watcher. The end-to-end platform test
		// goes through the Arena, version-specific approvals and promotion.
		exec("UPDATE agent_versions SET lifecycle_state='CANARY' WHERE agent_id=$1 AND version=$2", a.agent, version)
		exec("UPDATE evolution_campaigns SET status='CANARY_ACTIVE',canary_started_at=now() WHERE id=$1", c.ID)
		return c
	}
	c := start(2)
	if _, err := s.Decide(ctx, a.scope, a.agent, c.ID, "start-trial"); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("business traffic substituted by creator trials: %v", err)
	}
	// Neither the owner's personal runs nor another app using the same Agent
	// are valid substitutes for the target app's live traffic.
	outcome(t, db, a, a.sid, 1, false)
	unenrolled := submit(ordinary, "old", "other", 1)
	if err := repo.RecordNegativeFeedbackWithReason(api.WithInitiatingParticipant(ctx, actor), ordinary, unenrolled.RunID, api.FeedbackWrongTool); err != nil {
		t.Fatal(err)
	}
	baseline := submit(business, "old", "baseline", 1)
	var assigned int
	if err := db.QueryRowContext(ctx, "SELECT evolution_version FROM sessions WHERE id=$1", baseline.SessionID).Scan(&assigned); err != nil || assigned != 1 {
		t.Fatal("old room not frozen", assigned, err)
	}
	key := room("business")
	sid := store.ExternalSessionID("business", a.agent, key)
	next, err := catalog.RouteBusinessRoom(ctx, business, a.agent, sid)
	if err != nil || next.Version.Version != 2 {
		t.Fatal("candidate prediction", next.Version.Version, err)
	}
	child, err := catalog.RouteNewSession(ctx, business, a.agent, sid)
	if err != nil || child.Version.Version != 1 {
		t.Fatal("delegated child exposed to canary", child.Version.Version, err)
	}
	candidate := submit(business, key, "candidate", 2)
	tick()
	rows, err := s.List(ctx, a.scope, a.agent)
	if err != nil || len(rows) != 1 || rows[0].Trial == nil || !rows[0].Trial.BusinessTraffic ||
		rows[0].Trial.Feedback == nil || *rows[0].Trial.Feedback != (wire.ConversationFeedbackTrial{}) ||
		rows[0].Trial.BaselineRuns != 1 || rows[0].Trial.CandidateRuns != 1 || rows[0].Trial.BaselineSessionID != "" ||
		rows[0].Trial.Briefings != nil || rows[0].Trial.Outcomes != nil {
		t.Fatalf("incorrect cohort totals: %+v, %v", rows, err)
	}
	var receipts int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM evolution_canary_enrollments WHERE campaign_id=$1", c.ID).Scan(&receipts); err != nil || receipts != 2 {
		t.Fatal("wrong enrollment count", receipts, err)
	}
	if err := repo.RecordNegativeFeedback(api.WithInitiatingParticipant(ctx, actor), business, candidate.RunID); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Watch(ctx); err != nil || n != 0 {
		t.Fatal("pending vote did not block promotion", n, err)
	}
	tick()
	if n, err := s.Watch(ctx); err != nil || n != 1 {
		t.Fatal("negative vote failed to reverse canary", n, err)
	}
	if snap, err := catalog.ResolveSession(ctx, business, a.agent, sid, 1); err != nil || snap.Version.Version != 1 {
		t.Fatal("rollback did not fence candidate", err)
	}
	start(3)
	submit(business, key, "after-rollback", 1)
	exec("UPDATE tenant_apps SET status='DISABLED' WHERE id='business'")
	replacement := create("replacement", true)
	submit(replacement, room("replacement"), "unrelated", 1)
	if n, err := s.Watch(ctx); err != nil || n != 1 {
		t.Fatal("revocation did not retire campaign", n, err)
	}
	rows, err = s.List(ctx, a.scope, a.agent)
	if err != nil || len(rows) != 2 || rows[0].Status != wire.RolledBack || rows[1].Status != wire.RolledBack {
		t.Fatal("replaced app inherited campaign", err)
	}
	pendingCohortFixture(t, db, s, a, 4, "pending")
	exec("UPDATE tenant_apps SET status='DISABLED' WHERE id='replacement'")
	if n, err := s.Watch(ctx); err != nil || n != 1 {
		t.Fatal("revocation left an orphaned campaign", n, err)
	}
}

// Start from an actual business vote. The suite helper exercises evaluation,
// a worker takeover, scored revisions and evidence verification at approval.
func (f businessFixture) promotionReady(t *testing.T) (wire.Campaign, store.IngressReceipt, store.IngressReceipt) {
	t.Helper()
	ctx := t.Context()
	receipt := f.submit(f.owner, "old", "seed", 1)
	runs := store.NewPostgres(f.db)
	if err := runs.RecordNegativeFeedback(api.WithInitiatingParticipant(ctx, f.actor), f.owner, receipt.RunID); err != nil {
		t.Fatal(err)
	}
	f.tick()
	rows, err := f.storage.List(ctx, f.a.scope, f.a.agent)
	if err != nil || len(rows) != 1 || rows[0].Status != wire.Queued || rows[0].BusinessFeedbackCount != 1 {
		t.Fatal("aggregate vote did not schedule an isolated campaign", err)
	}
	pending := completeAgentSuiteForApproval(t, f.db, f.storage, f.a, rows[0])
	live, err := f.storage.Decide(ctx, f.a.scope, f.a.agent, pending.ID, "approve")
	if err != nil || live.Status != wire.CanaryActive || live.BusinessFeedbackCount != 1 {
		t.Fatal("approval", err)
	}
	base := f.submit(f.owner, "old", "base", 1)
	winner := f.submit(f.owner, f.room("business"), "candidate", live.Winner)
	f.tick()
	return live, base, winner
}

func TestBusinessConcurrentRollout(t *testing.T) {
	for _, scenario := range []string{"promote", "feedback", "disable"} {
		t.Run(scenario, func(t *testing.T) {
			f := newBusinessFixture(t)
			c, base, candidate := f.promotionReady(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			type result struct {
				n   int
				err error
			}
			const replicas = 4
			done := make(chan result, replicas+1)
			start := make(chan struct{})
			want := wire.Promoted
			var disable *sql.Tx
			switch scenario {
			case "feedback":
				want = wire.RolledBack
				// A producer holding a not-yet-committed inbox reference
				// must exclude a watcher until the vote commits or aborts.
				tx, err := f.db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				if _, err = tx.ExecContext(ctx, `INSERT INTO run_stream_events(session_id,seq_no,run_id,event_type,data)
					SELECT session_id,max(seq_no)+1,$2,'agent.feedback.negative','{}' FROM run_stream_events
					WHERE session_id=$1 GROUP BY session_id`, candidate.SessionID, candidate.RunID); err != nil {
					t.Fatal(err)
				}
				if n, err := f.storage.Watch(ctx); err != nil || n != 0 {
					t.Fatal("watcher passed an in-flight vote", n, err)
				}
				if err = tx.Rollback(); err != nil {
					t.Fatal(err)
				}
				repo := store.NewPostgres(f.db)
				if err := repo.RecordNegativeFeedback(api.WithInitiatingParticipant(ctx, f.actor), f.owner, candidate.RunID); err != nil {
					t.Fatal(err)
				}
				// Race the scheduler's inbox deletion and outcome update
				// against four independent watchdog transactions.
				go func() {
					<-start
					_, err := (scheduler.Pulse{DB: f.db}).Tick(ctx)
					done <- result{err: err}
				}()
			case "disable":
				want = wire.RolledBack
				var err error
				disable, err = f.db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer disable.Rollback()
				if _, err = disable.ExecContext(ctx, "UPDATE tenant_apps SET status='DISABLED' WHERE id='business'"); err != nil {
					t.Fatal(err)
				}
			}
			for range replicas {
				go func() {
					<-start
					n, err := f.storage.Watch(ctx)
					done <- result{n, err}
				}()
			}
			close(start)
			if disable != nil {
				// Observe the watcher's campaign lock before releasing the
				// app row. This forces the grant recheck to cross our commit.
				for {
					var marker int
					err := f.db.QueryRowContext(ctx, `SELECT 1 FROM evolution_campaigns
					 WHERE id=$1 FOR KEY SHARE SKIP LOCKED`, c.ID).Scan(&marker)
					if errors.Is(err, sql.ErrNoRows) {
						break
					}
					if err != nil {
						t.Fatal(err)
					}
					time.Sleep(time.Millisecond)
				}
				if err := disable.Commit(); err != nil {
					t.Fatal(err)
				}
			}
			changed, workers := 0, replicas
			if scenario == "feedback" {
				workers++
			}
			for range workers {
				r := <-done
				if r.err != nil {
					t.Fatal(r.err)
				}
				changed += r.n
			}
			// The first wave can legitimately precede the projection.
			n, err := f.storage.Watch(ctx)
			if err != nil || changed+n != 1 {
				t.Fatal("watchers must decide exactly once", changed, n, err)
			}
			rows, err := f.storage.List(ctx, f.a.scope, f.a.agent)
			if err != nil || len(rows) != 1 || rows[0].Status != want || rows[0].BusinessFeedbackCount != 1 {
				t.Fatalf("expected %s, got %+v, %v", want, rows, err)
			}
			var latest int
			if err = f.db.QueryRowContext(ctx, "SELECT latest_version FROM agent_definitions WHERE id=$1", f.a.agent).Scan(&latest); err != nil {
				t.Fatal(err)
			}
			if want == wire.Promoted {
				if latest != c.Winner {
					t.Fatal("promotion lost", latest)
				}
				catalog := registry.NewPostgres(f.db)
				for sid, v := range map[string]int{base.SessionID: 1, candidate.SessionID: c.Winner} {
					snap, err := catalog.ResolveSession(ctx, f.owner, f.a.agent, sid, v)
					if err != nil || snap.Version.Version != v {
						t.Fatal("room lost assignment after promotion", v, err)
					}
				}
				f.submit(f.owner, "fresh", "post-promotion", c.Winner)
				// A late vote belongs to the current revision. It cannot
				// undo a committed promotion or bypass the admission cooldown.
				if err := store.NewPostgres(f.db).RecordNegativeFeedback(api.WithInitiatingParticipant(ctx, f.actor), f.owner, candidate.RunID); err != nil {
					t.Fatal(err)
				}
				f.tick()
				if n, err := f.storage.Watch(ctx); err != nil || n != 0 {
					t.Fatal("late vote reopened a retired campaign", n, err)
				}
				rows, err := f.storage.List(ctx, f.a.scope, f.a.agent)
				if err != nil || len(rows) != 1 || rows[0].Status != wire.Promoted {
					t.Fatal("late feedback bypassed cooldown", err)
				}
			} else if latest != 1 {
				t.Fatal("rollback published a candidate", latest)
			}
		})
	}
}
