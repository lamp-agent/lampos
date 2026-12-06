package storage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/runner"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	_ "github.com/lib/pq"
)

// This fixture owns its schema; other packages may be running the same
// migrations or writing evaluation data on the primary in parallel.
func evalPostgresFixture(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN to exercise PostgreSQL")
	}
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	schema := "lamp_eval_" + hex.EncodeToString(suffix[:])
	if _, err := admin.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP SCHEMA " + schema + " CASCADE"); err != nil {
			t.Error(err)
		}
	})
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		q.Set("search_path", schema+",public")
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path=" + schema + ",public"
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func applyEvalMigration(t *testing.T, db *sql.DB, name string) {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "..", "deploy", "postgres", "migrations", name))
	if err != nil {
		t.Fatal(err)
	}
	if err = pgpool.ApplyMigration(t.Context(), db, body); err != nil {
		t.Fatal(name, err)
	}
}

func evalUser(t *testing.T, db *sql.DB, owner api.Scope) string {
	t.Helper()
	hash := sha256.Sum256([]byte(owner.TenantID))
	var id string
	if err := db.QueryRow("INSERT INTO users(tenant_id,subject) VALUES ($1,$2) RETURNING id", hash[:], owner.UserID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func evalMatrixFixture() eval.RunResult {
	ts := time.Date(2026, 1, 2, 3, 4, 5, 1000999, time.UTC)
	r := eval.RunResult{ID: "00000000-0000-0000-0000-00000000000a", Suite: "suite", StartedAt: ts, FinishedAt: ts.Add(time.Minute), K: 2}
	zero := float64(0)
	for _, name := range []string{"second", "first"} {
		v := eval.VariantResult{Variant: eval.Variant{Name: name}}
		// Deliberately interleave cases and trials; lexicographic reassembly
		// would change the published report.
		for _, trial := range []struct {
			id string
			n  int
		}{{"z", 2}, {"a", 1}, {"z", 1}, {"a", 2}} {
			tr := eval.TrialResult{CaseID: trial.id, Trial: trial.n, Status: eval.TrialPassed,
				Grade: &eval.Grade{Score: 1, Passed: true}, Episode: eval.EpisodeResult{Output: json.RawMessage(`{"answer":42}`)}}
			if trial.id == "z" {
				tr.Episode.Metrics.ElapsedMS = &zero
			}
			v.Trials = append(v.Trials, tr)
		}
		r.Variants = append(r.Variants, v)
	}
	return r
}

func TestPostgresEvalMatrixRepository(t *testing.T) {
	ctx := context.Background()
	db := evalPostgresFixture(t)
	migrations, err := filepath.Glob(filepath.Join("..", "..", "deploy", "postgres", "migrations", "*.up.sql"))
	if err != nil || len(migrations) == 0 {
		t.Fatalf("missing PostgreSQL migrations: %v", err)
	}
	for _, name := range migrations {
		applyEvalMigration(t, db, filepath.Base(name))
	}
	s := NewPostgres(db)
	a := api.Scope{TenantID: "tenant-a", UserID: "same"}
	b := api.Scope{TenantID: "tenant-b", UserID: "same"}
	c := api.Scope{TenantID: "tenant-a", UserID: "other"}
	evalUser(t, db, a)
	evalUser(t, db, b)
	r := evalMatrixFixture()
	r.AgentTarget = eval.AgentTarget{AgentID: "computer-operator", AgentVersion: 2}
	r.Mode = "bff"
	for i := range r.Variants {
		for j := range r.Variants[i].Trials {
			tr := &r.Variants[i].Trials[j]
			tr.Episode.AgentTarget = r.AgentTarget
			tr.Category = "stream"
		}
	}
	input, cache := int64(12), int64(0)
	r.Variants[0].Trials[0].Episode.Metrics.PromptTokens = &input
	r.Variants[0].Trials[0].Episode.Metrics.CachedPromptTokens = &cache
	if err := runner.RecomputeMetrics(&r); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(ctx, c, r); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unprovisioned owner: %v", err)
	}
	evalUser(t, db, c)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < cap(errs); i++ {
		wg.Add(1)
		go func() { defer wg.Done(); errs <- s.Save(ctx, a, r) }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal("concurrent retry", err)
		}
	}
	got, err := s.Get(ctx, a, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	checkMatrix := func(got eval.RunResult) {
		t.Helper()
		match := len(got.Variants) == 2 && got.StartedAt.Equal(r.StartedAt) && got.FinishedAt.Equal(r.FinishedAt)
		if !match {
			t.Fatal("run header changed", got)
		}
		for i, v := range got.Variants {
			if len(v.Trials) != 4 || v.Variant.Name != r.Variants[i].Variant.Name {
				t.Fatal("variant changed", v)
			}
			for j, tr := range v.Trials {
				want := r.Variants[i].Trials[j]
				if tr.CaseID != want.CaseID || tr.Trial != want.Trial || (tr.Episode.Metrics.ElapsedMS == nil) != (want.Episode.Metrics.ElapsedMS == nil) {
					t.Fatal("trial changed", tr)
				}
			}
		}
	}
	checkMatrix(got)
	checkMetrics := func() {
		t.Helper()
		for i, v := range r.Variants {
			var actual sql.NullFloat64
			err := db.QueryRowContext(ctx, "SELECT prefix_cache_hit_ratio FROM eval_variant_metrics WHERE run_id=$1 AND agent_id=$2 AND agent_version=$3 AND variant=$4", r.ID, r.AgentID, r.AgentVersion, v.Variant.Name).Scan(&actual)
			if err != nil || actual.Valid != (i == 0) || actual.Float64 != 0 {
				t.Fatalf("typed view %s: %+v %v", v.Variant.Name, actual, err)
			}
		}
		summaries, err := s.List(ctx, a, "", 1)
		if err != nil || len(summaries) != 1 || summaries[0].AgentTarget != r.AgentTarget || summaries[0].Mode != "bff" || summaries[0].Variants[0].Tracks["stream"].Cases != 2 {
			t.Fatal("list lost report dimensions", summaries, err)
		}
	}
	checkMetrics()
	applyEvalMigration(t, db, "0012_eval_v2_metrics.down.sql")
	check, err := s.Get(ctx, a, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	checkMatrix(check)
	applyEvalMigration(t, db, "0012_eval_v2_metrics.up.sql")
	checkMetrics()
	if err := s.Save(ctx, a, got); err != nil {
		t.Fatal("retry after jsonb round trip", err)
	}
	changed := r
	changed.Suite = "other suite"
	if err := s.Save(ctx, a, changed); !errors.Is(err, api.ErrConflict) {
		t.Fatal("immutable ID", err)
	}
	for _, other := range []api.Scope{b, c} {
		if err := s.Save(ctx, other, r); !errors.Is(err, ErrNotFound) {
			t.Fatal("foreign ID collision", err)
		}
		if _, err := s.Get(ctx, other, r.ID); !errors.Is(err, ErrNotFound) {
			t.Fatal("foreign read", err)
		}
		if rows, err := s.List(ctx, other, "", 5); err != nil || len(rows) != 0 {
			t.Fatal("foreign list", rows, err)
		}
		if _, err := s.List(ctx, other, r.ID, 5); !errors.Is(err, ErrNotFound) {
			t.Fatal("foreign cursor", err)
		}
	}
	next := r
	next.ID = "00000000-0000-0000-0000-00000000000b"
	next.StartedAt = r.StartedAt.Add(-800 * time.Nanosecond)
	if err := s.Save(ctx, a, next); err != nil {
		t.Fatal(err)
	}
	page, err := s.List(ctx, a, "", 1)
	if err != nil || len(page) != 1 || page[0].ID != next.ID || !page[0].StartedAt.Equal(next.StartedAt) {
		t.Fatal("first page (microsecond tie)", page, err)
	}
	page, err = s.List(ctx, a, next.ID, 1)
	if err != nil || len(page) != 1 || page[0].ID != r.ID {
		t.Fatal("next page", page, err)
	}
	if _, err = db.Exec("ALTER TABLE eval_case_results ADD CONSTRAINT reject_new_run CHECK(run_id<>'00000000-0000-0000-0000-00000000000c')"); err != nil {
		t.Fatal(err)
	}
	fail := r
	fail.ID = "00000000-0000-0000-0000-00000000000c"
	if err = s.Save(ctx, a, fail); err == nil {
		t.Fatal("committed rejected projection")
	}
	if _, err = s.Get(ctx, a, fail.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("failed transaction retained a header", err)
	}
}

func TestPostgresEvalMigrationKeepsLegacyAndMatrix(t *testing.T) {
	ctx := context.Background()
	db := evalPostgresFixture(t)
	applyEvalMigration(t, db, "0001_core_identity_and_runs.up.sql")
	a := api.Scope{TenantID: "tenant", UserID: "legacy"}
	user := evalUser(t, db, a)
	var legacyID string
	if err := db.QueryRow(`INSERT INTO eval_runs(user_id,suite,revision,configuration,status)
        VALUES ($1,'historic','v0','["legacy"]','PASSED') RETURNING id`, user).Scan(&legacyID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO eval_case_results(run_id,case_id,passed,score,evidence,duration_us)
		VALUES ($1,'old',true,1,'{"trials":"pre-matrix"}',50)`, legacyID); err != nil {
		t.Fatal(err)
	}
	applyEvalMigration(t, db, "0003_call_and_eval_timelines.up.sql")
	r := evalMatrixFixture()
	s := NewPostgres(db)
	if err := s.Save(ctx, a, r); err != nil {
		t.Fatal(err)
	}
	applyEvalMigration(t, db, "0003_call_and_eval_timelines.down.sql")
	var legacyOK bool
	if err := db.QueryRow(`SELECT r.configuration='["legacy"]'::jsonb AND c.evidence='{"trials":"pre-matrix"}'::jsonb AND c.duration_us=50
        FROM eval_runs r JOIN eval_case_results c ON r.id=c.run_id WHERE r.id=$1`, legacyID).Scan(&legacyOK); err != nil || !legacyOK {
		t.Fatal("changed pre-matrix history", legacyOK, err)
	}
	applyEvalMigration(t, db, "0003_call_and_eval_timelines.up.sql")
	var traces, missing, measured int
	if err := db.QueryRow("SELECT count(*) FROM eval_case_trials WHERE run_id=$1", r.ID).Scan(&traces); err != nil || traces != 8 {
		t.Fatal("lost trial rows", traces, err)
	}
	if err := db.QueryRow(`SELECT count(*) FILTER(WHERE elapsed_ms IS NULL),count(*) FILTER(WHERE elapsed_ms=0)
		FROM eval_case_trials WHERE run_id=$1`, r.ID).Scan(&missing, &measured); err != nil || missing != 4 || measured != 4 {
		t.Fatal("trial telemetry lost availability", missing, measured, err)
	}
	if err := db.QueryRow(`SELECT count(*) FILTER(WHERE duration_us IS NULL),count(*) FILTER(WHERE duration_us=0)
        FROM eval_case_results WHERE run_id=$1`, r.ID).Scan(&missing, &measured); err != nil || missing != 1 || measured != 1 {
		t.Fatal("missing and zero milliseconds conflated", missing, measured, err)
	}
	rows, err := s.List(ctx, a, "", 10)
	if err != nil || len(rows) != 1 || rows[0].ID != r.ID {
		t.Fatal("matrix listing of upgraded database", rows, err)
	}
	got, err := s.Get(ctx, a, r.ID)
	if err != nil || len(got.Variants) != 2 || len(got.Variants[0].Trials) != 4 {
		t.Fatal("failed to restore full report", err)
	}
}
