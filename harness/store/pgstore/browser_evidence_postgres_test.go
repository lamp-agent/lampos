package pgstore

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPostgresBrowserEvidenceMigrationRoundTrip(t *testing.T) {
	repo, _ := isolatedDispatchPools(t)
	for _, direction := range []string{"down", "up"} {
		file := filepath.Join("..", "..", "..", "deploy", "postgres", "migrations", "0017_browser_trace_crystallization."+direction+".sql")
		script, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := repo.db.ExecContext(t.Context(), string(script)); err != nil {
			t.Fatalf("%s: %v", direction, err)
		}
		var tables, columns int
		var gap bool
		err = repo.db.QueryRowContext(t.Context(), `SELECT
			(SELECT count(*) FROM information_schema.tables WHERE table_schema=current_schema()
			 AND table_name IN ('browser_action_traces','browser_workflow_receipts','evolution_browser_workflows')),
			(SELECT count(*) FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='friction_signals'
			 AND column_name IN ('broken_skill_digest','failed_step','recovery_run_id')),
			EXISTS(SELECT FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='agent_runs'
			 AND column_name='browser_trace_incomplete' AND is_nullable='NO' AND column_default='false')`).Scan(&tables, &columns, &gap)
		want := 0
		if direction == "up" {
			want = 3
		}
		if err != nil || tables != want || columns != want || gap != (direction == "up") {
			t.Fatalf("%s tables=%d columns=%d incomplete=%t: %v", direction, tables, columns, gap, err)
		}
	}
}
