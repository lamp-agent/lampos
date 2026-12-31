package scheduler

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func beforeWeaveIndex(t *testing.T) string {
	t.Helper()
	previous := strings.Replace(weaveCandidate, "AND s.last_seq_no>s.last_weaved_seq_no", "", 1)
	if previous == weaveCandidate {
		t.Fatal("missing physical tail predicate")
	}
	return previous
}

// Compare every eligible session and both sequence bounds in one snapshot,
// independent of LIMIT, lock acquisition or which physical plan PostgreSQL chose.
func compareWeaveRows(t *testing.T, db *sql.DB, idle time.Duration, want int) {
	t.Helper()
	all := func(query string) string {
		prefix, _, ok := strings.Cut(query, "ORDER BY s.last_activity_at,s.id LIMIT 1")
		if !ok {
			t.Fatal("unexpected weave ordering")
		}
		return prefix
	}
	query := `WITH original AS (` + all(beforeWeaveIndex(t)) + `), candidate AS (` + all(weaveCandidate) + `),
		diff AS ((TABLE original EXCEPT ALL TABLE candidate) UNION ALL (TABLE candidate EXCEPT ALL TABLE original))
		SELECT (SELECT count(*) FROM original), (SELECT count(*) FROM diff)`
	var n, delta int
	if err := db.QueryRowContext(t.Context(), query, idle.Microseconds()).Scan(&n, &delta); err != nil || n != want || delta != 0 {
		t.Fatalf("original rows=%d want=%d differences=%d err=%v", n, want, delta, err)
	}
}

func TestIdleWeaveVisibleHeadAndLockedRows(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	db, _, sid := fixture(t)
	_, err := db.ExecContext(ctx, `INSERT INTO sessions
		(dot_id,kind,agent_id,title,last_seq_no,last_weaved_seq_no,active_head_seq_no,last_activity_at,weave_retry_at)
		SELECT s.dot_id,'TASK_SUBSESSION',s.agent_id,x.title,x.physical,x.covered,x.head,
			now()-x.age*interval '1 hour',CASE WHEN x.retry THEN now()+interval '1 day' END
		FROM sessions s CROSS JOIN (VALUES
			('visible',90,4,10,22,false),
			('legacy',130,61,NULL,20,false),
			('rewound',90,6,6,25,false),
			('behind',90,7,6,24,false),
			('covered',90,90,NULL,24,false),
			('retry',90,3,10,25,true),
			('fresh',90,3,10,0,false)
		) x(title,physical,covered,head,age,retry) WHERE s.id=$1`, sid)
	if err != nil {
		t.Fatal(err)
	}
	p := Pulse{DB: db, BatchSize: 1, WeaveIdleAfter: time.Hour}
	compareWeaveRows(t, db, p.WeaveIdleAfter, 2)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var locked string
	if err = tx.QueryRowContext(ctx, `SELECT id FROM sessions WHERE title='visible' FOR UPDATE`).Scan(&locked); err != nil {
		t.Fatal(err)
	}
	tick := func(want int) {
		t.Helper()
		got, err := p.Tick(ctx)
		if err != nil || got.Weaves != want {
			t.Fatalf("weaves=%d want=%d err=%v", got.Weaves, want, err)
		}
	}
	tick(1)
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	tick(1)
	tick(0)
	var windows string
	err = db.QueryRowContext(ctx, `SELECT string_agg(
		s.title||'='||(r.input->>'weave_start_seq')||'-'||(r.input->>'weave_end_seq'),',' ORDER BY r.enqueue_no)
		FROM agent_runs r JOIN sessions s ON s.id=r.session_id WHERE r.origin='MEMORY_WEAVE'`).Scan(&windows)
	if err != nil || windows != "legacy=62-125,visible=5-10" {
		t.Fatalf("wrong active ranges %q, err=%v", windows, err)
	}
}

type weaveCost struct {
	Planning  float64 `json:"planning_ms"`
	Execution float64 `json:"execution_ms"`
	Shared    int     `json:"shared_blocks"`
	Indexed   bool    `json:"idle_index"`
}

func explainWeave(t *testing.T, db *sql.DB, query string, idle time.Duration) weaveCost {
	t.Helper()
	var raw []byte
	err := db.QueryRowContext(t.Context(), "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) "+query, idle.Microseconds()).Scan(&raw)
	if err != nil {
		t.Fatal(err)
	}
	var result []struct {
		Planning  float64 `json:"Planning Time"`
		Execution float64 `json:"Execution Time"`
		Plan      struct {
			Hits  int `json:"Shared Hit Blocks"`
			Reads int `json:"Shared Read Blocks"`
		}
	}
	if err = json.Unmarshal(raw, &result); err != nil || len(result) != 1 {
		t.Fatal("invalid EXPLAIN output")
	}
	r := result[0]
	return weaveCost{r.Planning, r.Execution, r.Plan.Hits + r.Plan.Reads, bytes.Contains(raw, []byte("sessions_idle_weave"))}
}

// Opt in only on a disposable fixture. Do not turn host timing into a CI assertion.
func TestIdleWeaveCandidatePlan(t *testing.T) {
	if os.Getenv("LAMP_IDLE_WEAVE_PLAN") != "1" {
		t.Skip("run deploy/tests/idle_weave_plan.py")
	}
	db, _, sid := fixture(t)
	previous := beforeWeaveIndex(t)
	const idle = 168 * time.Hour
	const population = 32768
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(t.Context(), statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO sessions (dot_id,kind,agent_id,last_seq_no,last_activity_at)
		SELECT s.dot_id,'TASK_SUBSESSION',s.agent_id,2,now()-n*interval '1 second'
		FROM sessions s CROSS JOIN generate_series(1,$2::int) n WHERE s.id=$1`, sid, population)
	for rows, scenario := range []string{"fresh", "sparse"} {
		if rows == 1 {
			exec(`INSERT INTO sessions (dot_id,kind,agent_id,last_seq_no,active_head_seq_no,last_weaved_seq_no,last_activity_at)
				SELECT s.dot_id,'TASK_SUBSESSION',s.agent_id,12,h.head,5,now()-h.age*interval '1 hour'
				FROM sessions s CROSS JOIN (VALUES (3,220),(10,200)) h(head,age) WHERE s.id=$1`, sid)
		}
		exec("ANALYZE sessions")
		compareWeaveRows(t, db, idle, rows)
		explainWeave(t, db, previous, idle)
		explainWeave(t, db, weaveCandidate, idle)
		for pair := range 10 {
			var before, after weaveCost
			if pair%2 == 0 {
				before = explainWeave(t, db, previous, idle)
				after = explainWeave(t, db, weaveCandidate, idle)
			} else {
				after = explainWeave(t, db, weaveCandidate, idle)
				before = explainWeave(t, db, previous, idle)
			}
			row, err := json.Marshal(map[string]any{"scenario": scenario, "recent_sessions": population,
				"eligible": rows, "set_difference": 0, "pair": pair + 1, "candidate_first": pair%2 == 1,
				"before": before, "candidate": after})
			if err != nil {
				t.Fatal(err)
			}
			fmt.Printf("WEAVE_PLAN %s\n", row)
		}
	}
}
