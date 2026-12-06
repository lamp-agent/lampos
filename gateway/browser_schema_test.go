package gateway

import (
	"database/sql"
	"os"
	"testing"
)

func TestPostgresBrowserWorkflowReadiness(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN for browser readiness tests")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal("open isolated schema")
	}
	defer db.Close()
	if err := checkBrowserWorkflowSchema(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(t.Context(), "ALTER TABLE browser_workflow_receipts RENAME COLUMN receipt TO incomplete"); err != nil {
		t.Fatal(err)
	}
	if checkBrowserWorkflowSchema(t.Context(), db) == nil {
		t.Fatal("worker accepted a partial migration")
	}
}
