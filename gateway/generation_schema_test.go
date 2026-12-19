package gateway

import (
	"database/sql"
	"os"
	"testing"

	"github.com/lamp-agent/lampos/gateway/agenteval"
)

func TestPostgresGenerationSchemaRequiresActiveTriggers(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for readiness tests")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal("open isolated generation test schema")
	}
	defer db.Close()
	ctx := t.Context()
	if err := agenteval.CheckGenerationSchema(ctx, db); err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct{ table, trigger string }{
		{"speculative_mutations", "advance_tool_generation"},
		{"session_timeline_operations", "advance_timeline_generation"},
		{"canvas_revisions", "advance_canvas_generation"},
		{"sessions", "advance_lineage_generation"},
		{"memories", "advance_fact_generation"},
		{"user_core_memory_blocks", "advance_core_generation"},
		{"episodic_digests", "advance_digest_generation"},
	} {
		if _, err := db.ExecContext(ctx, "ALTER TABLE "+item.table+" DISABLE TRIGGER "+item.trigger); err != nil {
			t.Fatal(err)
		}
		if err := agenteval.CheckGenerationSchema(ctx, db); err == nil {
			t.Fatalf("accepted disabled trigger %s", item.trigger)
		}
		if _, err := db.ExecContext(ctx, "ALTER TABLE "+item.table+" ENABLE TRIGGER "+item.trigger); err != nil {
			t.Fatal(err)
		}
	}
}
